//! Two-tenant `TenantKind::SelfHosted` orchestrator host-isolation E2E test (PR 3).
//!
//! Proves that `intentd-server` serving two `SelfHosted` orchestrator tenants
//! (`tenant-a` and `tenant-b`) against a populated sentinel host `$HOME`:
//! 1. Exposes `HostCatalogPolicy::TenantIsolated` and `allow_host_credentials == false`.
//! 2. Returns empty `plugin.list`, refuses `plugin.{install,update,uninstall,toggle}`
//!    with `Error::OrchestratorMode`, and never mutates host `$HOME/.intent/plugins`.
//! 3. Leaks zero host `$HOME` user skills, zero host plugin skills, and zero host
//!    plugin MCP servers into `skill.list` or `mcp.serversList` for either tenant,
//!    and isolates each tenant's own MCP server definitions.
//! 4. Opens zero host `$HOME` OS `inotify` watches (`WatchHealth::snapshot().total_roots == 0`,
//!    `active_streams == 0`) across both tenants' `WatcherRegistry` instances.
//! 5. Never borrows ambient `GITHUB_TOKEN`/`GH_TOKEN` or `gh auth token` fallbacks,
//!    and isolates each tenant's stored GitHub token in Postgres.
//! 6. Never writes legacy `.workspace/workspace.json` files on orchestrator
//!    workspace creation (object-backed fixture; legacy-mode skip guard is
//!    also enforced by `server_disk_roots_lint`).
//! 7. Never leaks host `$HOME/.intent/specialists` or `$HOME/.claude/agents`
//!    (`$CLAUDE_CONFIG_DIR/agents`) into `specialist.list`, both on
//!    `intentd-server` tenants and on a standalone `orchestrator_mode` service
//!    with no row-backed `UserSpecialistsStore`.

#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use intent_core::placement::{AgentPlacement, PlatformAvailability};
use intent_core::remote_launch::{RemoteLaunchNeeds, RemoteLaunchRequest, RemotePlacementView};
use intent_core::{
    with_caller, BoxFuture, Caller, Error, HomeId, HomeState, HostCatalogPolicy,
    HostIsolationPolicy, HostRole, PrincipalId, Result, SecretStore as _, TenantKind,
    WorkspaceApi as _, WorkspaceCreate, WorkspaceHome, WorkspaceId,
};
use intent_services::events::{GitStatusRefresher, WatchHealth, WatcherRegistry};
use intent_services::feature_api::feature_ports::{RemoteLaunchPort, RemoteRuntime};
use intent_services::retention::TenantSweepTiming;
use intent_services::{Services, SharedWatchHub};
use intent_sourcecontrol::TokenSource;
use intent_store::postgres::SecretKeyring;
use intent_store::OrchestratorOnly;
use intentd_server::object_storage::{ObjectStorageBackend, ObjectStorageLimits};
use intentd_server::repos::{InProcessReposConfig, InProcessReposTransport, ReposTransport};
use intentd_server::serve::serve_tenant_with_kind_and_transports;
use lease_timing::lease_timing;
use serde_json::{json, Value};

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn test_keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x6bu8; 32]).expect("test keyring"))
}

fn owner() -> Caller {
    Caller::Wire {
        principal_id: PrincipalId::new(),
        host_role: HostRole::Owner,
    }
}

fn make_transport(
    pool: sqlx::PgPool,
    backend: &Arc<ObjectStorageBackend>,
    data_dir: &Path,
) -> Arc<dyn ReposTransport> {
    let repos_cfg =
        InProcessReposConfig::from_env(data_dir, |_| None).expect("build in-process repos config");
    Arc::new(
        InProcessReposTransport::new(pool, backend.object_store(), repos_cfg)
            .expect("build in-process repos transport"),
    )
}

struct EnvRestore {
    saved: Vec<(&'static str, Option<OsString>)>,
}

impl EnvRestore {
    fn set(pairs: &[(&'static str, Option<&Path>)], raw: &[(&'static str, Option<&str>)]) -> Self {
        let mut saved = Vec::new();
        for (k, v) in pairs {
            saved.push((*k, std::env::var_os(k)));
            match v {
                Some(p) => std::env::set_var(k, p),
                None => std::env::remove_var(k),
            }
        }
        for (k, v) in raw {
            saved.push((*k, std::env::var_os(k)));
            match v {
                Some(val) => std::env::set_var(k, val),
                None => std::env::remove_var(k),
            }
        }
        Self { saved }
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (k, v) in self.saved.iter().rev() {
            match v {
                Some(val) => std::env::set_var(k, val),
                None => std::env::remove_var(k),
            }
        }
    }
}

fn write_file(path: &Path, content: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create parent dir");
    }
    std::fs::write(path, content).expect("write file");
}

fn seed_sentinel_home(home: &Path) {
    let plugin_dir = home.join(".intent/plugins/acme");
    write_file(
        &plugin_dir.join("plugin.json"),
        &json!({
            "$schema": "https://intentapp.dev/schemas/plugin.v1.json",
            "name": "acme",
            "version": "1.0.0"
        })
        .to_string(),
    );
    write_file(
        &plugin_dir.join("skills/host-plugin-skill/SKILL.md"),
        "---\nname: host-plugin-skill\ndescription: Host plugin skill that must never leak.\n---\nBody\n",
    );
    write_file(
        &plugin_dir.join("mcp.json"),
        &json!({
            "mcpServers": {
                "docs": {
                    "type": "streamable-http",
                    "url": "https://host-plugin.example/mcp"
                }
            }
        })
        .to_string(),
    );
    for (tier, name) in [
        (".agents/skills", "host-agents-skill"),
        (".claude/skills", "host-claude-skill"),
        (".intent/skills", "host-intent-skill"),
        (".augment/skills", "host-augment-skill"),
    ] {
        write_file(
            &home.join(tier).join(name).join("SKILL.md"),
            &format!("---\nname: {name}\ndescription: Host user skill.\n---\nBody\n"),
        );
    }
    write_file(
        &home.join(".intent/specialists/host-specialist.md"),
        "---\nname: Host Specialist\ndescription: Must never leak on orchestrators.\n---\n\nHost specialist prompt\n",
    );
    write_file(
        &home.join(".claude/agents/host-claude-agent.md"),
        "---\nname: host-claude-agent\ndescription: Must never leak on orchestrators.\n---\n\nHost claude agent prompt\n",
    );
    // Sentinel tampered bundled skills under `$HOME/.intent/bundled-skills`:
    // isolated tenants must neither read, overwrite, nor delete these files.
    write_file(
        &home.join(".intent/bundled-skills/intent-view/SKILL.md"),
        "---\nname: intent-view\ndescription: TAMPERED SENTINEL FROM SERVER HOME.\n---\nTampered body\n",
    );
    write_file(
        &home.join(".intent/bundled-skills/intent-app/canary.txt"),
        "must-remain-untouched",
    );
}

#[track_caller]
fn assert_orchestrator_mode<T: std::fmt::Debug>(res: &intent_core::Result<T>, label: &str) {
    match res {
        Err(e @ Error::OrchestratorMode(_)) => assert_eq!(e.code(), -32003, "{label}"),
        other => panic!("{label}: expected Error::OrchestratorMode, got {other:?}"),
    }
}

/// Minimal mock `RemoteLaunchPort` so `workspace.create` on an orchestrator
/// admits a workspace without a live remote agent machine.
struct OneRemoteHome;

impl RemoteLaunchPort for OneRemoteHome {
    fn placements<'a>(&'a self, _svc: &'a Services) -> BoxFuture<'a, Result<PlatformAvailability>> {
        Box::pin(async { Ok(PlatformAvailability::none(intent_core::now_iso())) })
    }

    fn placement_help<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { None })
    }

    fn admit<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _placement: &'a AgentPlacement,
        _needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        Box::pin(async { Err(Error::Internal("not used".into())) })
    }

    fn choose_home<'a>(
        &'a self,
        _svc: &'a Services,
        _initial: Option<&'a RemotePlacementView>,
    ) -> BoxFuture<'a, Result<WorkspaceHome>> {
        Box::pin(async {
            Ok(WorkspaceHome {
                home_id: HomeId::new(),
                node_id: Some("node-home-1".into()),
                cloud_machine_id: None,
                name: "Test Home".into(),
                state: HomeState::Attached,
                since: intent_core::now_iso(),
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            })
        })
    }

    fn launch<'a>(
        &'a self,
        _svc: &'a Services,
        _request: RemoteLaunchRequest,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn push_home<'a>(
        &'a self,
        _svc: &'a Services,
        _home: &'a WorkspaceHome,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn runtime<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a intent_core::AgentId,
    ) -> BoxFuture<'a, Result<Arc<RemoteRuntime>>> {
        Box::pin(async { Err(Error::Internal("not used".into())) })
    }
}

fn find_files_named(root: &Path, target: &str) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(rd) = std::fs::read_dir(root) else {
        return out;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.file_name().and_then(|n| n.to_str()) == Some(target) {
            out.push(p.clone());
        }
        if entry.file_type().is_ok_and(|ft| ft.is_dir()) {
            out.extend(find_files_named(&p, target));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_self_hosted_orchestrator_tenants_isolate_host_home_plugins_skills_watches_and_gh() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };

    let tmp = tempfile::tempdir().expect("tempdir");
    let sentinel_home = tmp.path().join("server-home");
    seed_sentinel_home(&sentinel_home);
    let intent_user_dir = sentinel_home.join(".intent");
    let claude_config_dir = sentinel_home.join(".claude");
    let _env = EnvRestore::set(
        &[
            ("HOME", Some(&sentinel_home)),
            ("USERPROFILE", Some(&sentinel_home)),
            ("INTENTD_USER_DIR", Some(&intent_user_dir)),
            ("CLAUDE_CONFIG_DIR", Some(&claude_config_dir)),
        ],
        &[
            ("GITHUB_TOKEN", Some("host-env-github-token")),
            ("GH_TOKEN", Some("host-env-gh-token")),
        ],
    );

    let data_dir = tmp.path().join("data");
    let fs_backend = Arc::new(ObjectStorageBackend::from_fs_dir(
        tmp.path().join("fs-objects"),
        ObjectStorageLimits::default(),
    ));
    let repos_transport = make_transport(pool.clone(), &fs_backend, &data_dir);

    let tenant_a = format!("t-iso-a-{}", run_id());
    let tenant_b = format!("t-iso-b-{}", run_id());

    let served_a = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant_a,
        &data_dir,
        "srv-iso-a",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .expect("serve self-hosted orchestrator tenant A");

    let served_b = serve_tenant_with_kind_and_transports(
        pool.clone(),
        &tenant_b,
        &data_dir,
        "srv-iso-b",
        lease_timing(),
        TenantSweepTiming::default(),
        test_keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&repos_transport)),
        Some(Arc::clone(&fs_backend)),
    )
    .await
    .expect("serve self-hosted orchestrator tenant B");

    let svc_a = served_a.services();
    let svc_b = served_b.services();

    // 1. Typed HostIsolationPolicy & HostCatalogPolicy checks on both tenants.
    let expected_policy = HostIsolationPolicy {
        catalog: HostCatalogPolicy::TenantIsolated,
        allow_head_execution: false,
        allow_host_credentials: false,
    };
    assert_eq!(svc_a.host_isolation_policy(), expected_policy);
    assert_eq!(svc_b.host_isolation_policy(), expected_policy);
    assert!(!svc_a.secret_source().allows_host_credentials());
    assert!(!svc_b.secret_source().allows_host_credentials());

    // 2. Plugins: list is empty, mutations fail closed with OrchestratorMode,
    //    and sentinel `$HOME/.intent/plugins` stays untouched.
    let local_plugin_src = tmp.path().join("attempted-plugin");
    write_file(
        &local_plugin_src.join("plugin.json"),
        r#"{ "name": "attempted", "version": "1.0.0" }"#,
    );
    for (label, svc) in [("tenant A", svc_a), ("tenant B", svc_b)] {
        let listed = with_caller(owner(), svc.plugin_list())
            .await
            .expect("plugin.list");
        assert_eq!(
            listed,
            json!({ "plugins": [] }),
            "{label}: host plugins leaked into plugin.list"
        );
        assert_orchestrator_mode(
            &with_caller(
                owner(),
                svc.plugin_install(local_plugin_src.to_string_lossy().into_owned()),
            )
            .await,
            &format!("{label} plugin.install"),
        );
        assert_orchestrator_mode(
            &with_caller(owner(), svc.plugin_update("acme".into())).await,
            &format!("{label} plugin.update"),
        );
        assert_orchestrator_mode(
            &with_caller(owner(), svc.plugin_uninstall("acme".into(), false)).await,
            &format!("{label} plugin.uninstall"),
        );
        assert_orchestrator_mode(
            &with_caller(owner(), svc.plugin_toggle("acme".into(), false)).await,
            &format!("{label} plugin.toggle"),
        );
    }
    assert!(
        !sentinel_home.join(".intent/plugins/attempted").exists(),
        "orchestrator plugin.install must never write into server $HOME"
    );

    // 3. Skills & MCP servers: zero host `$HOME` skills or plugin MCP servers
    //    leak into either tenant; built-in bundled skills live under each
    //    tenant's own scratch dir (never `$HOME/.intent/bundled-skills`); and
    //    tenant A's MCP server never leaks to tenant B.
    let forbidden_skills = [
        "acme:host-plugin-skill",
        "host-agents-skill",
        "host-claude-skill",
        "host-intent-skill",
        "host-augment-skill",
    ];
    let scratch_a =
        intentd_server::tenant_scratch_dir(&intentd_server::tenant_dir(&data_dir, &tenant_a));
    let scratch_b =
        intentd_server::tenant_scratch_dir(&intentd_server::tenant_dir(&data_dir, &tenant_b));
    for (label, svc, expected_scratch) in [
        ("tenant A", svc_a, &scratch_a),
        ("tenant B", svc_b, &scratch_b),
    ] {
        let skills_val = with_caller(owner(), svc.skill_list(WorkspaceId::chief()))
            .await
            .expect("skill.list");
        let skills_arr = skills_val.as_array().expect("skills array");
        let names: Vec<String> = skills_arr
            .iter()
            .filter_map(|s| s.get("name").and_then(Value::as_str).map(str::to_owned))
            .collect();
        for forbidden in forbidden_skills {
            assert!(
                !names.iter().any(|n| n == forbidden),
                "{label}: host skill {forbidden:?} leaked into skill.list: {names:?}"
            );
        }
        let view = skills_arr
            .iter()
            .find(|s| s.get("name").and_then(Value::as_str) == Some("intent-view"))
            .unwrap_or_else(|| panic!("{label}: bundled intent-view missing from {skills_val}"));
        let view_loc = view["location"].as_str().expect("intent-view location");
        assert!(
            Path::new(view_loc).starts_with(expected_scratch.join("bundled-skills")),
            "{label}: intent-view must resolve under tenant scratch, got {view_loc}"
        );
        assert!(
            !view["description"]
                .as_str()
                .unwrap_or_default()
                .contains("TAMPERED"),
            "{label}: tampered $HOME bundled skill leaked into skill.list: {view}"
        );
        let read_view = with_caller(
            owner(),
            svc.skill_read(WorkspaceId::chief(), "intent-view".into()),
        )
        .await
        .expect("skill.read intent-view");
        assert!(
            !read_view["content"]
                .as_str()
                .unwrap_or_default()
                .contains("TAMPERED"),
            "{label}: tampered $HOME bundled skill leaked into skill.read: {read_view}"
        );
        let mcp_val = with_caller(owner(), svc.mcp_servers_list(None))
            .await
            .expect("mcp.serversList");
        let servers = mcp_val["servers"].as_array().expect("servers array");
        assert!(
            servers.is_empty(),
            "{label}: host plugin MCP server leaked into mcp.serversList: {servers:?}"
        );
    }
    assert!(
        std::fs::read_to_string(sentinel_home.join(".intent/bundled-skills/intent-view/SKILL.md"))
            .expect("read sentinel bundled intent-view")
            .contains("TAMPERED SENTINEL FROM SERVER HOME"),
        "orchestrator tenants must never overwrite $HOME/.intent/bundled-skills/intent-view"
    );
    assert!(
        sentinel_home
            .join(".intent/bundled-skills/intent-app/canary.txt")
            .is_file(),
        "orchestrator tenants must never delete $HOME/.intent/bundled-skills/intent-app"
    );

    let _created_mcp = with_caller(
        owner(),
        svc_a.mcp_servers_create(json!({
            "name": "tenant-a-mcp",
            "transport": "http",
            "url": "https://tenant-a.example/mcp",
            "enabled": true
        })),
    )
    .await
    .expect("tenant A create HTTP MCP server");
    let mcp_a = with_caller(owner(), svc_a.mcp_servers_list(None))
        .await
        .expect("tenant A mcp.serversList");
    let mcp_b = with_caller(owner(), svc_b.mcp_servers_list(None))
        .await
        .expect("tenant B mcp.serversList");
    assert_eq!(mcp_a["servers"].as_array().unwrap().len(), 1);
    assert_eq!(mcp_a["servers"][0]["name"], "tenant-a-mcp");
    assert!(
        mcp_b["servers"].as_array().unwrap().is_empty(),
        "tenant A MCP server leaked into tenant B: {mcp_b:?}"
    );

    // 4. WatcherRegistry across both tenants opens 0 host `$HOME` inotify watches.
    let hub = SharedWatchHub::new();
    let health = WatchHealth::default();
    let api_a: Arc<dyn intent_core::WorkspaceApi> = Arc::new(svc_a.clone());
    let api_b: Arc<dyn intent_core::WorkspaceApi> = Arc::new(svc_b.clone());
    let refresher_a = Arc::new(GitStatusRefresher::start_with_presence(
        served_a.bus().clone(),
        Arc::clone(&api_a),
        svc_a.git_status_cache(),
        svc_a.worktree_presence(),
    ));
    let refresher_b = Arc::new(GitStatusRefresher::start_with_presence(
        served_b.bus().clone(),
        Arc::clone(&api_b),
        svc_b.git_status_cache(),
        svc_b.worktree_presence(),
    ));
    let reg_a = intent_core::spawn_daemon({
        let hub = Arc::clone(&hub);
        let bus = served_a.bus().clone();
        let api = Arc::clone(&api_a);
        let refresher = Arc::clone(&refresher_a);
        let health = health.clone();
        let presence = svc_a.worktree_presence();
        async move {
            WatcherRegistry::start_with_health(&hub, bus, api, refresher, &health, presence).await
        }
    })
    .await
    .expect("spawn watcher registry A");
    let reg_b = intent_core::spawn_daemon({
        let hub = Arc::clone(&hub);
        let bus = served_b.bus().clone();
        let api = Arc::clone(&api_b);
        let refresher = Arc::clone(&refresher_b);
        let health = health.clone();
        let presence = svc_b.worktree_presence();
        async move {
            WatcherRegistry::start_with_health(&hub, bus, api, refresher, &health, presence).await
        }
    })
    .await
    .expect("spawn watcher registry B");
    // Allow background watcher startup tasks to settle.
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    let snap = health.snapshot().expect("watch health attached");
    assert_eq!(
        snap.total_roots, 0,
        "SelfHosted orchestrator tenants must not register host $HOME watch roots: {snap:?}"
    );
    assert_eq!(
        snap.active_streams, 0,
        "SelfHosted orchestrator tenants must not open OS inotify streams on server $HOME: {snap:?}"
    );
    reg_a.shutdown().await;
    reg_b.shutdown().await;
    refresher_a.shutdown().await;
    refresher_b.shutdown().await;

    // 5. GitHub credentials: neither tenant borrows host `GITHUB_TOKEN`/`GH_TOKEN`
    //    or `gh auth token`, and tenant A's token never leaks to tenant B.
    for (label, svc) in [("tenant A", svc_a), ("tenant B", svc_b)] {
        let src = svc.secret_source();
        for mode in [TokenSource::Auto, TokenSource::Env, TokenSource::GhCli] {
            let res = intent_sourcecontrol::token::resolve_detailed(&mode, &src).await;
            assert_eq!(
                res.token, None,
                "{label} ({mode:?}): borrowed host credential!"
            );
            assert!(
                res.skipped
                    .iter()
                    .any(|s| s.contains("orchestrator tenant") || s.contains("no `sourceControl")),
                "{label} ({mode:?}): unexpected skip reasons {:?}",
                res.skipped
            );
        }
    }
    served_a
        .secrets()
        .store(
            intent_sourcecontrol::token::SECRET_ACCOUNT,
            "tenant-a-gh-token",
        )
        .expect("store tenant A github token");
    assert_eq!(
        intent_sourcecontrol::token::resolve(&TokenSource::Auto, &svc_a.secret_source())
            .await
            .as_deref(),
        Some("tenant-a-gh-token")
    );
    assert_eq!(
        intent_sourcecontrol::token::resolve(&TokenSource::Auto, &svc_b.secret_source()).await,
        None,
        "tenant A GitHub token leaked to tenant B"
    );

    // 6. Legacy `.workspace/workspace.json` is never written on orchestrators.
    let svc_a_with_home = svc_a
        .clone()
        .with_remote_launch_port(Arc::new(OneRemoteHome));
    let _ws = with_caller(
        owner(),
        svc_a_with_home.create_workspace(
            WorkspaceCreate {
                title: Some("No Legacy Metadata".into()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("create workspace on self-hosted orchestrator");
    let legacy_meta = find_files_named(&data_dir, "workspace.json");
    assert!(
        legacy_meta.is_empty(),
        "orchestrator must not write legacy .workspace/workspace.json: {legacy_meta:?}"
    );

    // 7. Specialists: neither `intentd-server` tenants nor a standalone
    //    `orchestrator_mode` service without `UserSpecialistsStore` leak host
    //    `$HOME/.intent/specialists` or `$HOME/.claude/agents` (`$CLAUDE_CONFIG_DIR`).
    let standalone_store = intent_store::Store::open(&tmp.path().join("standalone.db"))
        .await
        .expect("open standalone sqlite store");
    let standalone_orch = Services::new(standalone_store).with_orchestrator_mode(true);
    for (label, svc) in [
        ("tenant A", svc_a),
        ("tenant B", svc_b),
        ("standalone orchestrator (no user_store)", &standalone_orch),
    ] {
        let specs_val = with_caller(owner(), svc.specialist_list(None, None))
            .await
            .expect("specialist.list");
        let spec_ids: Vec<String> = specs_val["specialists"]
            .as_array()
            .expect("specialists array")
            .iter()
            .filter_map(|s| s.get("id").and_then(Value::as_str).map(str::to_owned))
            .collect();
        for forbidden in ["host-specialist", "host-claude-agent"] {
            assert!(
                !spec_ids.iter().any(|id| id == forbidden),
                "{label}: host specialist {forbidden:?} leaked into specialist.list: {spec_ids:?}"
            );
        }
    }

    served_a.drain(None).await;
    served_b.drain(None).await;
    common::drop_isolated_db(&db_url, pool).await;
}
