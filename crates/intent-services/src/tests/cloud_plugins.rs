//! A cloud tenant (`TenantKind::Cloud`, monorepo cloud accounts design
//! §6.8) has no plugins: the plugin folder is the server process's own
//! (`PluginPaths::user`), shared by every tenant the process serves, so a
//! cloud tenant must not write it or read another tenant's plugins from it.
//! `plugin.install` (a `path` or a git source), `plugin.update`,
//! `plugin.uninstall` and `plugin.toggle` are refused with `cloud-managed`,
//! and `plugin.list` is empty. The transport refuses the mutations before
//! any handler runs (`catalog::CLOUD_TENANT_REFUSED_METHODS`); these tests
//! pin the service gate behind it. A self-hosted tenant is unchanged.

use intent_core::{Error, TenantKind, WorkspaceApi};

use crate::test_support::retire_workspace::fixture;
use crate::test_support::test_tempdir;

#[track_caller]
fn assert_cloud_managed<T: std::fmt::Debug>(result: &intent_core::Result<T>, what: &str) {
    match result {
        Err(e @ Error::CloudManaged(_)) => assert_eq!(e.code(), -32003, "{what}"),
        other => panic!("{what}: expected cloud-managed, got {other:?}"),
    }
}

#[track_caller]
fn assert_not_cloud_managed<T: std::fmt::Debug>(result: &intent_core::Result<T>, what: &str) {
    assert!(
        !matches!(result, Err(Error::CloudManaged(_))),
        "{what}: a self-hosted tenant must not be refused as cloud-managed, got {result:?}"
    );
}

/// A plugin folder on the server's own disk: a `path` source.
fn local_plugin() -> (tempfile::TempDir, String) {
    let dir = test_tempdir("intentd-cloud-plugin-");
    let root = dir.path().join("demo");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(
        root.join(crate::plugins::MANIFEST_FILE),
        r#"{ "name": "demo", "version": "1.0.0" }"#,
    )
    .unwrap();
    let source = root.to_string_lossy().into_owned();
    (dir, source)
}

#[intent_test_macros::daemon_test]
async fn a_cloud_tenant_refuses_a_path_plugin_source() {
    let f = fixture().await;
    let cloud = f.svc.clone().with_tenant_kind(TenantKind::Cloud);
    let (_dir, source) = local_plugin();
    assert_cloud_managed(&cloud.plugin_install(source).await, "path source");
    assert_cloud_managed(
        &cloud.plugin_install("~/plugins/demo".into()).await,
        "home-relative path source",
    );
}

#[intent_test_macros::daemon_test]
async fn a_cloud_tenant_refuses_a_git_plugin_source_on_a_private_host() {
    let f = fixture().await;
    let cloud = f.svc.clone().with_tenant_kind(TenantKind::Cloud);
    for url in [
        "https://127.0.0.1/o/plugin.git",
        "https://10.0.0.5/o/plugin.git",
        "https://169.254.169.254/latest/meta-data",
        "http://github.com/o/plugin.git",
        "git@github.com:o/plugin.git",
    ] {
        assert_cloud_managed(&cloud.plugin_install(url.into()).await, url);
    }
}

#[intent_test_macros::daemon_test]
async fn a_cloud_tenant_refuses_every_plugin_change() {
    let f = fixture().await;
    let cloud = f.svc.clone().with_tenant_kind(TenantKind::Cloud);
    assert_cloud_managed(
        &cloud
            .plugin_install("https://github.com/o/plugin.git".into())
            .await,
        "public git source",
    );
    assert_cloud_managed(&cloud.plugin_update("demo".into()).await, "plugin.update");
    assert_cloud_managed(
        &cloud.plugin_uninstall("demo".into(), false).await,
        "plugin.uninstall",
    );
    assert_cloud_managed(
        &cloud.plugin_toggle("demo".into(), false).await,
        "plugin.toggle",
    );
}

#[intent_test_macros::daemon_test]
async fn a_cloud_tenant_lists_no_plugins() {
    let f = fixture().await;
    let cloud = f.svc.clone().with_tenant_kind(TenantKind::Cloud);
    assert_eq!(
        cloud.plugin_list().await.unwrap(),
        serde_json::json!({ "plugins": [] })
    );
}

#[track_caller]
fn assert_orchestrator_mode<T: std::fmt::Debug>(result: &intent_core::Result<T>, what: &str) {
    match result {
        Err(e @ Error::OrchestratorMode(_)) => assert_eq!(e.code(), -32003, "{what}"),
        other => panic!("{what}: expected orchestrator-mode, got {other:?}"),
    }
}

#[intent_test_macros::daemon_test]
async fn a_self_hosted_orchestrator_refuses_plugin_changes_and_lists_no_plugins() {
    let f = fixture().await;
    let orch = f
        .svc
        .clone()
        .with_tenant_kind(TenantKind::SelfHosted)
        .with_orchestrator_mode(true);
    let (_dir, source) = local_plugin();
    assert_eq!(
        orch.plugin_list().await.unwrap(),
        serde_json::json!({ "plugins": [] })
    );
    assert_orchestrator_mode(&orch.plugin_install(source).await, "path source");
    assert_orchestrator_mode(
        &orch
            .plugin_install("https://github.com/o/plugin.git".into())
            .await,
        "git source",
    );
    assert_orchestrator_mode(&orch.plugin_update("demo".into()).await, "plugin.update");
    assert_orchestrator_mode(
        &orch.plugin_uninstall("demo".into(), false).await,
        "plugin.uninstall",
    );
    assert_orchestrator_mode(
        &orch.plugin_toggle("demo".into(), false).await,
        "plugin.toggle",
    );
}

#[intent_test_macros::daemon_test]
async fn a_self_hosted_tenant_keeps_plugin_changes() {
    let f = fixture().await;
    let own = f.svc.clone().with_tenant_kind(TenantKind::SelfHosted);
    let (_dir, source) = local_plugin();
    assert_not_cloud_managed(&own.plugin_install(source).await, "path source");
    assert_not_cloud_managed(
        &own.plugin_install("https://127.0.0.1/o/plugin.git".into())
            .await,
        "private git source",
    );
    assert_not_cloud_managed(&own.plugin_update("demo".into()).await, "plugin.update");
    assert_not_cloud_managed(
        &own.plugin_uninstall("demo".into(), false).await,
        "plugin.uninstall",
    );
    assert_not_cloud_managed(
        &own.plugin_toggle("demo".into(), false).await,
        "plugin.toggle",
    );
    assert_not_cloud_managed(&own.plugin_list().await, "plugin.list");
}
