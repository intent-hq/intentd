//! A tenant's repository context and file watchers, as `intentd serve`
//! starts them for its one backend. Its settings live in its Postgres row
//! and are followed there (`crate::settings`), so no `config.toml` is
//! watched.
//!
//! The watchers see the checkouts on head. A workspace whose home is on a
//! machine is watched there (the machine's `HomeWatches`): its file and
//! git-status events arrive as `homeEvents` and are published for the
//! workspace (`Services::publish_home_events`). Head neither watches nor
//! scans its own copy of such a workspace ([`HeadCheckouts`]): a scan of
//! that stale copy would overwrite the home's status.

use std::sync::Arc;

use intent_app::tenant::Admission;
use intent_core::tenant_fence::SelfFence;
use intent_core::{BoxFuture, Result, Workspace, WorkspaceApi, WorkspaceId, WorkspaceListFilter};
use intent_services::{EventBus, GitStatusRefresher, Services, WatchHealth, WatcherRegistry};

/// Restore the tenant's GitLab repository binding from its settings and
/// secrets, before its work starts (`intentd` does it at start). Without a
/// binding the GitLab repository features stay unavailable; the tenant
/// still serves.
pub(crate) async fn restore_repository_binding(services: &Services) {
    if services.refuse_owner_start("restore_repository_binding") {
        return;
    }
    if let Err(error) = services.initialize_gitlab_repository_binding().await {
        tracing::debug!(%error, "repository GitLab binding remains unavailable at startup");
    }
}

/// Start the tenant's repository metadata prewarm, its file and `.git`
/// watchers with the git-status refresher, and register their stop on
/// `runner`. Nothing starts once
/// `admission` refuses.
pub(crate) fn start(
    services: &Services,
    bus: &EventBus,
    admission: &impl Admission,
    runner: &mut SelfFence,
) {
    if !admission.allowed() || services.refuse_owner_start("tenant_watch::start") {
        return;
    }
    let prewarm = services.clone();
    runner.adopt_task(intent_core::spawn_daemon(async move {
        prewarm.prewarm_repository_metadata().await;
    }));

    let api: Arc<dyn WorkspaceApi> = Arc::new(HeadCheckouts::new(services.clone()));
    let git_status_refresher = Arc::new(GitStatusRefresher::start_with_presence(
        bus.clone(),
        api.clone(),
        services.git_status_cache(),
        services.worktree_presence(),
    ));
    let hub = intent_services::SharedWatchHub::new();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (spec_stop, spec_stopped) = tokio::sync::oneshot::channel::<()>();
    let user_specialists_watcher = services.specialists_user_store().map(|user_store| {
        let services = services.clone();
        let bus = bus.clone();
        intent_core::spawn_daemon(watch_row_backed_user_specialists(
            services,
            bus,
            user_store,
            spec_stopped,
        ))
    });
    let watchers = {
        let services = services.clone();
        let bus = bus.clone();
        let refresher = git_status_refresher.clone();
        intent_core::spawn_daemon(async move {
            // Each OS registration can block its thread (macOS `fseventsd`):
            // keep it off the workers serving the tenant, as `intentd` does.
            let registry = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(WatcherRegistry::start_with_health(
                    &hub,
                    bus,
                    api,
                    refresher,
                    &WatchHealth::default(),
                    services.worktree_presence(),
                ))
            });
            let _ = stopped.await;
            registry.shutdown().await;
        })
    };
    runner.on_tasks(move || async move {
        let _ = stop.send(());
        let _ = spec_stop.send(());
        let abort = watchers.abort_handle();
        let spec_abort = user_specialists_watcher
            .as_ref()
            .map(tokio::task::JoinHandle::abort_handle);
        let joined = tokio::time::timeout(STOP_BUDGET, async {
            tokio::join!(
                async {
                    let _ = watchers.await;
                },
                async {
                    if let Some(handle) = user_specialists_watcher {
                        let _ = handle.await;
                    }
                },
                git_status_refresher.shutdown(),
            );
        })
        .await;
        if joined.is_err() {
            // An overrun fence step ends the process: cut the watchers short
            // instead (dropping them aborts their tasks).
            abort.abort();
            if let Some(abort) = spec_abort {
                abort.abort();
            }
            tracing::warn!("the tenant's watchers did not stop in time; aborted");
        }
    });
}

/// Emit `specialists:changed` for a tenant's active workspaces whenever its
/// Postgres-backed user specialists change, without opening any local checkout
/// or host OS file watches.
async fn watch_row_backed_user_specialists(
    services: Services,
    bus: EventBus,
    user_store: Arc<dyn intent_core::UserSpecialistsSnapshot>,
    mut stopped: tokio::sync::oneshot::Receiver<()>,
) {
    let mut seen_revision = user_store.revision();
    loop {
        let changed = tokio::select! {
            biased;
            _ = &mut stopped => break,
            changed = user_store.wait_changed(seen_revision) => changed,
        };
        if !changed {
            break;
        }
        seen_revision = user_store.revision();
        let Ok(workspaces) = services
            .store()
            .list_workspaces(WorkspaceListFilter::ACTIVE)
            .await
        else {
            continue;
        };
        for workspace in workspaces {
            let event = intent_store::NewEvent {
                workspace_id: workspace.id.clone(),
                timestamp: intent_core::now_iso(),
                event_type: intent_core::events::SPECIALISTS_CHANGED.to_owned(),
                actor: intent_services::system_actor(),
                session_id: None,
                correlation_id: None,
                parent_event_id: None,
                metadata: None,
                data: serde_json::json!({ "workspaceId": workspace.id.as_str() }),
            };
            let _ = bus.publish(&event).await;
        }
    }
}

/// How long the watchers may take to stop: under the fence's step budget
/// (`intent_core::tenant_fence::SELF_FENCE_STEP_BUDGET`, one second).
const STOP_BUDGET: std::time::Duration = std::time::Duration::from_millis(750);

/// The tenant's workspaces as head's watchers see them: a workspace homed on
/// a machine is left out of the list, is not watched here when it is
/// created, opened or unarchived (its watches stop when its home moves to a
/// machine), and reads as remote, so the git-status refresher does not scan
/// head's copy whatever triggers a refresh.
struct HeadCheckouts {
    services: Services,
    #[cfg(test)]
    between_reads: Option<Arc<intentd_test_support::PausePoint>>,
}

impl HeadCheckouts {
    fn new(services: Services) -> Self {
        Self {
            services,
            #[cfg(test)]
            between_reads: None,
        }
    }

    async fn homed_on_machine(&self, id: &WorkspaceId) -> Result<bool> {
        Ok(self
            .services
            .store()
            .get_workspace_home(id)
            .await?
            .is_some_and(|home| on_machine(&home)))
    }
}

fn on_machine(home: &intent_core::WorkspaceHome) -> bool {
    home.node_id.is_some() || home.cloud_machine_id.is_some()
}

impl WorkspaceApi for HeadCheckouts {
    fn tenant_kind(&self) -> intent_core::TenantKind {
        WorkspaceApi::tenant_kind(&self.services)
    }

    fn host_isolation_policy(&self) -> intent_core::HostIsolationPolicy {
        WorkspaceApi::host_isolation_policy(&self.services)
    }

    fn host_catalog_policy(&self) -> intent_core::HostCatalogPolicy {
        WorkspaceApi::host_catalog_policy(&self.services)
    }

    fn catalog_scope(&self) -> intent_core::CatalogScope {
        WorkspaceApi::catalog_scope(&self.services)
    }

    fn specialists_user_dir(&self) -> Option<std::path::PathBuf> {
        WorkspaceApi::specialists_user_dir(&self.services)
    }

    fn specialists_user_store(&self) -> Option<Arc<dyn intent_core::UserSpecialistsSnapshot>> {
        WorkspaceApi::specialists_user_store(&self.services)
    }

    fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
        Box::pin(async move {
            let mut workspace = WorkspaceApi::get_workspace(&self.services, id.clone()).await?;
            if !self.services.repository_host().holds_local_mirror()
                || self.homed_on_machine(&id).await?
            {
                workspace.is_remote = true;
            }
            Ok(workspace)
        })
    }

    fn watches_checkout_here(&self, id: WorkspaceId) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            if !self.services.repository_host().holds_local_mirror() {
                return false;
            }
            match self.homed_on_machine(&id).await {
                Ok(homed) => !homed,
                Err(error) => {
                    tracing::warn!(workspace = %id, %error, "workspace home read failed; not watching its checkout");
                    false
                }
            }
        })
    }

    fn list_workspaces(
        &self,
        filter: WorkspaceListFilter,
    ) -> BoxFuture<'_, Result<Vec<Workspace>>> {
        Box::pin(async move {
            if !self.services.repository_host().holds_local_mirror() {
                return Ok(Vec::new());
            }
            // Workspaces before homes: a workspace homed after the homes
            // read publishes a home change, which stops its watch.
            let workspaces = WorkspaceApi::list_workspaces(&self.services, filter).await?;
            #[cfg(test)]
            if let Some(pause) = &self.between_reads {
                pause.pause().await;
            }
            let homes = self.services.store().list_workspace_homes().await?;
            Ok(workspaces
                .into_iter()
                .filter(|workspace| !homes.get(&workspace.id).is_some_and(on_machine))
                .collect())
        })
    }
}

#[cfg(test)]
mod tests {
    use intent_core::{HomeId, HomeState, WorkspaceHome};
    use intentd_test_support::PausePoint;

    use super::*;

    /// A workspace homed on a machine while head lists its checkouts at boot
    /// is left out of the list: either the homes read sees the home, or the
    /// home change it publishes reaches the registry after the list.
    #[tokio::test]
    async fn a_workspace_homed_between_the_list_reads_is_left_out() {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("state.db"))
            .await
            .unwrap();
        let services = Services::new(store);
        let id = WorkspaceId("ws-homed".to_owned());
        let now = intent_core::now_iso();
        services
            .store()
            .insert_workspace(&Workspace {
                id: id.clone(),
                title: "homed".into(),
                branch: "main".into(),
                repository_path: Some(dir.path().to_string_lossy().into_owned()),
                created_at: now.clone(),
                updated_at: now,
                ..Default::default()
            })
            .await
            .unwrap();

        let pause = PausePoint::new("between head's list reads");
        let checkouts = HeadCheckouts {
            services: services.clone(),
            between_reads: Some(pause.clone()),
        };
        let mut list = intent_core::spawn_daemon(async move {
            WorkspaceApi::list_workspaces(&checkouts, WorkspaceListFilter::ACTIVE).await
        });
        assert!(pause.reached(&mut list).await.is_none());
        services
            .store()
            .set_workspace_home(
                &id,
                &WorkspaceHome {
                    home_id: HomeId::from("home-homed"),
                    node_id: Some("machine-1".to_owned()),
                    cloud_machine_id: None,
                    name: "machine".into(),
                    state: HomeState::Attached,
                    since: intent_core::now_iso(),
                    last_backup_at: None,
                    backup_warning: false,
                    setup: None,
                },
            )
            .await
            .unwrap();
        pause.release();

        let listed = list.await.unwrap().unwrap();
        assert!(
            listed.iter().all(|workspace| workspace.id != id),
            "head would watch its copy of a workspace homed on a machine: {:?}",
            listed
                .iter()
                .map(|workspace| &workspace.id)
                .collect::<Vec<_>>()
        );
    }

    /// Head's watchers follow the tenant's own user specialists, so a
    /// change there reaches its workspaces and not every tenant's.
    #[tokio::test]
    async fn head_watches_the_tenants_own_user_specialists() {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("state.db"))
            .await
            .unwrap();
        let tier = dir.path().join("specialists");
        let services = Services::new(store).with_specialist_dirs(Some(tier.clone()), None);
        let checkouts = HeadCheckouts::new(services);
        assert_eq!(WorkspaceApi::specialists_user_dir(&checkouts), Some(tier));
    }

    /// Head's watchers also follow a tenant's row-backed user specialists store.
    #[tokio::test]
    async fn head_watches_the_tenants_user_specialists_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("state.db"))
            .await
            .unwrap();
        let user_store = Arc::new(intent_services::UserSpecialistsStore::in_memory());
        let services = Services::new(store).with_user_specialists_store(user_store);
        let checkouts = HeadCheckouts::new(services);
        assert!(WorkspaceApi::specialists_user_store(&checkouts).is_some());
        assert_eq!(WorkspaceApi::specialists_user_dir(&checkouts), None);
    }

    /// Head's watchers must forward `TenantKind` so cloud tenants never watch
    /// the server host's `$HOME` skill or plugin directories (otherwise N
    /// cloud tenants exhaust `fs.inotify.max_user_instances` with EMFILE).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn head_forwards_cloud_tenant_kind_and_registers_zero_host_watches() {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("state.db"))
            .await
            .unwrap();
        let user_store = Arc::new(intent_services::UserSpecialistsStore::in_memory());
        let services = Services::new(store)
            .with_tenant_kind(intent_core::TenantKind::Cloud)
            .with_user_specialists_store(user_store);
        let checkouts = HeadCheckouts::new(services.clone());
        assert_eq!(
            WorkspaceApi::tenant_kind(&checkouts),
            intent_core::TenantKind::Cloud
        );

        let api: Arc<dyn WorkspaceApi> = Arc::new(checkouts);
        let bus = EventBus::new(services.store().clone());
        let refresher = Arc::new(GitStatusRefresher::start_with_presence(
            bus.clone(),
            api.clone(),
            services.git_status_cache(),
            services.worktree_presence(),
        ));
        let hub = intent_services::SharedWatchHub::new();
        let health = WatchHealth::default();
        let registry = intent_core::spawn_daemon({
            let hub = Arc::clone(&hub);
            let refresher = Arc::clone(&refresher);
            let health = health.clone();
            let presence = services.worktree_presence();
            async move {
                WatcherRegistry::start_with_health(&hub, bus, api, refresher, &health, presence)
                    .await
            }
        })
        .await
        .expect("spawn watcher registry");
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let snap = health.snapshot().expect("watch health attached");
        assert_eq!(
            snap.total_roots, 0,
            "cloud tenant registered host filesystem watches: {snap:?}"
        );
        assert_eq!(
            snap.active_streams, 0,
            "cloud tenant created OS inotify streams: {snap:?}"
        );
        registry.shutdown().await;
        refresher.shutdown().await;
    }

    /// Head's watchers must also forward `HostCatalogPolicy` so self-hosted
    /// orchestrators (where `tenant_kind == SelfHosted` and `orchestrator_mode == true`)
    /// never watch the server host's `$HOME` skill or plugin directories.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn head_forwards_self_hosted_orchestrator_host_catalog_policy_and_registers_zero_host_watches(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("state.db"))
            .await
            .unwrap();
        let user_store = Arc::new(intent_services::UserSpecialistsStore::in_memory());
        let bundled_dir = dir.path().join("tenant-scratch/bundled-skills");
        let services = Services::new(store)
            .with_orchestrator_mode(true)
            .with_tenant_kind(intent_core::TenantKind::SelfHosted)
            .with_bundled_skills_dir(bundled_dir.clone())
            .with_user_specialists_store(user_store);
        let checkouts = HeadCheckouts::new(services.clone());
        assert_eq!(
            WorkspaceApi::tenant_kind(&checkouts),
            intent_core::TenantKind::SelfHosted
        );
        assert_eq!(
            WorkspaceApi::host_catalog_policy(&checkouts),
            intent_core::HostCatalogPolicy::TenantIsolated
        );
        assert_eq!(
            WorkspaceApi::catalog_scope(&checkouts),
            intent_core::CatalogScope::tenant_isolated(Some(bundled_dir))
        );

        let api: Arc<dyn WorkspaceApi> = Arc::new(checkouts);
        let bus = EventBus::new(services.store().clone());
        let refresher = Arc::new(GitStatusRefresher::start_with_presence(
            bus.clone(),
            api.clone(),
            services.git_status_cache(),
            services.worktree_presence(),
        ));
        let hub = intent_services::SharedWatchHub::new();
        let health = WatchHealth::default();
        let registry = intent_core::spawn_daemon({
            let hub = Arc::clone(&hub);
            let refresher = Arc::clone(&refresher);
            let health = health.clone();
            let presence = services.worktree_presence();
            async move {
                WatcherRegistry::start_with_health(&hub, bus, api, refresher, &health, presence)
                    .await
            }
        })
        .await
        .expect("spawn watcher registry");
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let snap = health.snapshot().expect("watch health attached");
        assert_eq!(
            snap.total_roots, 0,
            "self-hosted orchestrator tenant registered host filesystem watches: {snap:?}"
        );
        assert_eq!(
            snap.active_streams, 0,
            "self-hosted orchestrator tenant created OS inotify streams: {snap:?}"
        );
        registry.shutdown().await;
        refresher.shutdown().await;
    }
}
