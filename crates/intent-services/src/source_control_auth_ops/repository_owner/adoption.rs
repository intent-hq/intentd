//! Settings publication and stored-source adoption share the original auth owner.
//! These objects contain metadata and original writer leases, never credentials.

use intent_core::settings_file::GitlabSettings;
use intent_core::{Error, FileSecretStore, Result};
use intent_sourcecontrol::{GitlabInstance, StoredCredential};
use serde_json::Value;

use super::secret_reader::load_material;
use super::{
    matches_host, Arc, GitlabCredentialGate, GitlabCredentialGuard, GitlabDescriptor, GitlabHost,
    GitlabWriteObserver, Mutex, PersistenceLease, RepositoryCredentialSource,
    RepositoryMutationKind, RepositoryWrite, SettledCredentialState, VerifiedRepositoryAccount,
};
use crate::settings::AsyncSecretStore;
use crate::settings_registry::{SettingsRegistry, SettingsSnapshot};

pub(crate) struct SettingsAttachment {
    pub(super) config: Mutex<GitlabSettings>,
    pub(super) fixtures: Vec<GitlabDescriptor>,
    pub(super) source: Option<std::path::PathBuf>,
    pub(super) store: Option<FileSecretStore>,
    pub(super) source_descriptor: Mutex<Option<GitlabDescriptor>>,
}

/// One explicit connect's original settings and validated full replacement.
pub(super) struct PreparedConnect {
    original: GitlabSettings,
    desired: GitlabSettings,
    changes: Vec<(String, Value)>,
}

/// One existing settings batch, including its compensation. It cannot be cloned
/// into a new owner, retargeted, serialized, or used with a different attachment.
pub(crate) struct RepositorySettingsWrite {
    write: Arc<RepositoryWrite>,
    original: GitlabSettings,
    desired: GitlabSettings,
    original_source: Option<GitlabDescriptor>,
    lease: Mutex<Option<PersistenceLease>>,
    secret_changed: std::sync::atomic::AtomicBool,
}

fn unavailable() -> Error {
    Error::Internal("repository credential settings require their original prepared owner".into())
}

/// Pure canonical identity validation. A transport override is NOT identity.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn logical_instance(config: &GitlabSettings) -> Result<GitlabInstance> {
    let bare = super::super::parse_gitlab_host(&config.host)
        .map_err(|_| Error::InvalidParams("invalid sourceControl.gitlab.host".into()))?;
    let instance =
        GitlabInstance::parse(config.instance_base_url.as_deref().unwrap_or(&config.host))
            .map_err(|_| {
                Error::InvalidParams("invalid sourceControl.gitlab.instanceBaseUrl".into())
            })?;
    let logical = GitlabHost::parse(instance.as_str()).map_err(|_| unavailable())?;
    if logical.host() != bare.host() {
        return Err(Error::InvalidParams(
            "GitLab instanceBaseUrl and host must name the same authority".into(),
        ));
    }
    Ok(instance)
}

pub(super) fn approved_descriptor(
    config: &GitlabSettings,
    fixtures: &[GitlabDescriptor],
) -> Option<GitlabDescriptor> {
    let instance = logical_instance(config).ok()?;
    let logical = GitlabHost::parse(instance.as_str()).ok()?;
    let endpoint = config
        .api_base_url
        .as_deref()
        .filter(|s| !s.trim().is_empty());
    let transport = endpoint.map_or_else(
        || Some(logical.clone()),
        |url| logical.clone().with_api_origin(url).ok(),
    )?;
    if transport.base_url() == logical.base_url() {
        return Some(GitlabDescriptor::new(instance));
    }
    fixtures
        .iter()
        .find(|d| d.instance() == &instance && matches_host(d, &transport))
        .cloned()
}

impl GitlabCredentialGate {
    pub(in crate::source_control_auth_ops) fn source_host_matches(
        &self,
        host: &GitlabHost,
    ) -> bool {
        let Some(owner) = self.repository.get() else {
            return true;
        };
        let Some(settings) = owner.settings.get() else {
            return true;
        };
        let Ok(config) = settings.config.lock() else {
            return false;
        };
        let Some(descriptor) = approved_descriptor(&config, &settings.fixtures) else {
            return false;
        };
        settings.source.is_some()
            && settings.store.is_some()
            && matches_host(&descriptor, host)
            && owner
                .descriptor
                .lock()
                .is_ok_and(|current| current.as_ref() == Some(&descriptor))
            && settings
                .source_descriptor
                .lock()
                .is_ok_and(|source| source.as_ref() == Some(&descriptor))
    }
    pub(in crate::source_control_auth_ops) fn prepare_connect(
        &self,
        registry: Option<&SettingsRegistry>,
        host: &mut GitlabHost,
    ) -> Result<Option<Arc<RepositoryWrite>>> {
        let Some(owner) = self
            .repository
            .get()
            .filter(|owner| owner.settings.get().is_some())
        else {
            return self
                .reserve(host, RepositoryMutationKind::Replace)
                .map_err(crate::pr_ops::map_sc_err);
        };
        let registry = registry.ok_or_else(unavailable)?;
        let original = registry.snapshot().effective.source_control.gitlab.clone();
        let settings = owner.settings.get().ok_or_else(unavailable)?;
        if *settings.config.lock().map_err(|_| unavailable())? != original
            || settings.source.is_none()
        {
            return Err(unavailable());
        }
        let requested =
            GitlabInstance::parse(host.logical_base_url()).map_err(|_| unavailable())?;
        let mut changes = Vec::new();
        if super::super::parse_gitlab_host(&original.host)?.host() != host.host() {
            changes.push((
                "sourceControl.gitlab.host".into(),
                Value::String(host.host().into()),
            ));
        }
        if logical_instance(&original).ok().as_ref() != Some(&requested) {
            changes.push((
                "sourceControl.gitlab.instanceBaseUrl".into(),
                Value::String(requested.as_str().into()),
            ));
        }
        let desired = registry
            .preview(&changes)?
            .effective
            .source_control
            .gitlab
            .clone();
        let descriptor =
            approved_descriptor(&desired, &settings.fixtures).ok_or_else(unavailable)?;
        if !matches_host(&descriptor, host) {
            // Only explicit connect may prepare a new logical host. Route its
            // bare target through the exact approved full candidate; ordinary
            // stored-token resolution never borrows this replacement authority.
            let bare = GitlabHost::parse(host.host()).map_err(|_| unavailable())?;
            if host.base_url() != bare.base_url() {
                return Err(unavailable());
            }
            let logical =
                GitlabHost::parse(descriptor.instance().as_str()).map_err(|_| unavailable())?;
            let prepared = desired
                .api_base_url
                .as_deref()
                .map_or_else(
                    || Ok(logical.clone()),
                    |endpoint| logical.clone().with_api_origin(endpoint),
                )
                .map_err(|_| unavailable())?;
            if !matches_host(&descriptor, &prepared) || prepared.host() != host.host() {
                return Err(unavailable());
            }
            *host = prepared;
        }
        let reservation = owner
            .writers
            .reserve(RepositoryMutationKind::Replace)
            .map_err(|_| unavailable())?;
        let mut write = Self::new_write(
            owner,
            Some(descriptor),
            reservation,
            RepositoryMutationKind::Replace,
        );
        Arc::get_mut(&mut write).ok_or_else(unavailable)?.connect = Some(PreparedConnect {
            original,
            desired,
            changes,
        });
        Ok(Some(write))
    }
    pub(crate) fn has_settings_boundary(&self) -> bool {
        self.repository
            .get()
            .is_some_and(|owner| owner.settings.get().is_some())
    }

    /// Install before adoption. The directory and attachment are never replaced.
    /// Pairing is established by the settings wrapper's explicit file constructor;
    /// arbitrary injected stores, even with similar contents, cannot attest it.
    pub(crate) fn install_settings_boundary(
        &self,
        registry: &SettingsRegistry,
        secrets: &AsyncSecretStore,
        store: &FileSecretStore,
        fixture: Option<GitlabDescriptor>,
    ) -> Result<()> {
        self.install_settings_fixtures(registry, secrets, store, fixture.into_iter().collect())
    }

    fn install_settings_fixtures(
        &self,
        registry: &SettingsRegistry,
        secrets: &AsyncSecretStore,
        store: &FileSecretStore,
        fixtures: Vec<GitlabDescriptor>,
    ) -> Result<()> {
        let owner = self.repository.get().ok_or_else(unavailable)?;
        let config = registry.snapshot().effective.source_control.gitlab.clone();
        let descriptor = approved_descriptor(&config, &fixtures);
        let source = secrets
            .is_paired_gitlab_store(store)
            .then(|| store.path().to_path_buf());
        owner
            .settings
            .set(SettingsAttachment {
                config: Mutex::new(config),
                fixtures,
                store: source.as_ref().map(|_| store.clone()),
                source,
                source_descriptor: Mutex::new(descriptor.clone()),
            })
            .map_err(|_| unavailable())?;
        *owner.descriptor.lock().map_err(|_| unavailable())? = descriptor;
        registry.install_repository_boundary(self.clone())?;
        secrets.install_repository_boundary(self.clone())?;
        Ok(())
    }

    /// Called after ordinary validation under credential -> secret -> revision
    /// gates. Reservations do not retire anything until a real effect begins.
    pub(crate) fn prepare_settings(
        &self,
        registry: &SettingsRegistry,
        candidate: &SettingsSnapshot,
        guard: &GitlabCredentialGuard,
    ) -> Result<Arc<RepositorySettingsWrite>> {
        if !Arc::ptr_eq(&self.mutex, &guard.mutex) {
            return Err(unavailable());
        }
        let owner = self.repository.get().ok_or_else(unavailable)?;
        let original = registry.snapshot().effective.source_control.gitlab.clone();
        let desired = candidate.effective.source_control.gitlab.clone();
        let settings = owner.settings.get().ok_or_else(unavailable)?;
        if *settings.config.lock().map_err(|_| unavailable())? != original {
            return Err(unavailable());
        }
        let reservation = owner
            .writers
            .reserve(RepositoryMutationKind::Replace)
            .map_err(|_| unavailable())?;
        let descriptor = approved_descriptor(&desired, &settings.fixtures);
        let write = Self::new_write(
            owner,
            descriptor,
            reservation,
            RepositoryMutationKind::Replace,
        );
        let original_source = settings
            .source_descriptor
            .lock()
            .map_err(|_| unavailable())?
            .clone();
        Ok(Arc::new(RepositorySettingsWrite {
            write,
            original,
            desired,
            original_source,
            lease: Mutex::new(Some(guard.lease())),
            secret_changed: std::sync::atomic::AtomicBool::new(false),
        }))
    }

    pub(crate) fn before_settings_publication(
        &self,
        old: &SettingsSnapshot,
        new: &SettingsSnapshot,
        write: Option<&RepositorySettingsWrite>,
        auth: Option<&RepositoryWrite>,
    ) -> Result<()> {
        let old = &old.effective.source_control.gitlab;
        let new = &new.effective.source_control.gitlab;
        if old == new {
            return Ok(());
        }
        logical_instance(new)?;
        let owner = self.repository.get().ok_or_else(unavailable)?;
        if let Some(write) = write {
            if !Arc::ptr_eq(owner, &write.write.owner)
                || !((old == &write.original && new == &write.desired)
                    || (old == &write.desired && new == &write.original))
            {
                return Err(unavailable());
            }
            return write.write.begin().map_err(crate::pr_ops::map_sc_err);
        }
        if let Some(auth) = auth {
            if !Arc::ptr_eq(owner, &auth.owner) {
                return Err(unavailable());
            }
            // The successful auth owner may publish only its captured root.
            let settings = owner.settings.get().ok_or_else(unavailable)?;
            if auth.descriptor.as_ref() != approved_descriptor(new, &settings.fixtures).as_ref()
                || auth.descriptor.is_none()
                || auth
                    .connect
                    .as_ref()
                    .is_some_and(|connect| old != &connect.original || new != &connect.desired)
            {
                return Err(unavailable());
            }
            return auth.begin().map_err(crate::pr_ops::map_sc_err);
        }
        Err(unavailable())
    }

    pub(crate) fn settings_published(&self, new: &SettingsSnapshot) {
        let Some(owner) = self.repository.get() else {
            return;
        };
        let Some(settings) = owner.settings.get() else {
            return;
        };
        let next = new.effective.source_control.gitlab.clone();
        if let (Ok(mut config), Ok(mut descriptor), Ok(mut source)) = (
            settings.config.lock(),
            owner.descriptor.lock(),
            settings.source_descriptor.lock(),
        ) {
            let new_descriptor = approved_descriptor(&next, &settings.fixtures);
            if *descriptor != new_descriptor {
                *source = None;
            }
            *config = next;
            *descriptor = new_descriptor;
        }
    }

    pub(crate) fn check_settings_secret(
        &self,
        write: Option<&RepositorySettingsWrite>,
    ) -> Result<()> {
        let owner = self.repository.get().ok_or_else(unavailable)?;
        let write = write.ok_or_else(unavailable)?;
        if !Arc::ptr_eq(owner, &write.write.owner) {
            return Err(unavailable());
        }
        write
            .write
            .before_write()
            .map_err(crate::pr_ops::map_sc_err)?;
        write
            .secret_changed
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// `isolated_transport` is the test services' own GitLab API base
    /// ([`crate::Services::with_gitlab_api_base_uri`]). Like every other
    /// reader it shadows `$INTENTD_GITLAB_API_BASE_URI`, but it is applied
    /// only after the descriptor check and only when the settings set no
    /// transport, so it can make a call fail locally but never approve one.
    fn stored_source_host(
        &self,
        registry: &SettingsRegistry,
        store: &FileSecretStore,
        allow_new: bool,
        isolated_transport: Option<&str>,
    ) -> Result<GitlabHost> {
        let owner = self.repository.get().ok_or_else(unavailable)?;
        let settings = owner.settings.get().ok_or_else(unavailable)?;
        if settings.source.as_deref() != Some(store.path()) {
            return Err(unavailable());
        }
        let current = registry.snapshot().effective.source_control.gitlab.clone();
        if *settings.config.lock().map_err(|_| unavailable())? != current {
            return Err(unavailable());
        }
        let descriptor =
            approved_descriptor(&current, &settings.fixtures).ok_or_else(unavailable)?;
        if !allow_new
            && settings
                .source_descriptor
                .lock()
                .map_err(|_| unavailable())?
                .as_ref()
                != Some(&descriptor)
        {
            return Err(unavailable());
        }
        let mut host =
            GitlabHost::parse(descriptor.instance().as_str()).map_err(crate::pr_ops::map_sc_err)?;
        let override_url = current
            .api_base_url
            .clone()
            .or_else(|| {
                isolated_transport
                    .is_none()
                    .then(|| std::env::var(super::super::GITLAB_API_BASE_URI_ENV).ok())
                    .flatten()
            })
            .filter(|v| !v.trim().is_empty());
        if let Some(endpoint) = &override_url {
            host = host
                .with_api_origin(endpoint)
                .map_err(crate::pr_ops::map_sc_err)?;
        }
        if !matches_host(&descriptor, &host) {
            return Err(unavailable());
        }
        match isolated_transport.filter(|v| override_url.is_none() && !v.trim().is_empty()) {
            Some(endpoint) => host
                .with_api_origin(endpoint)
                .map_err(crate::pr_ops::map_sc_err),
            None => Ok(host),
        }
    }
}

impl RepositorySettingsWrite {
    pub(crate) fn lease(&self) -> PersistenceLease {
        self.lease
            .lock()
            .unwrap()
            .as_ref()
            .expect("settings persistence requires its original credential lease")
            .clone()
    }
    pub(crate) fn native_retirement_pending(&self) -> bool {
        self.began() && self.write.native_retirement_pending()
    }
    pub(crate) async fn completed_source(
        &self,
        store: FileSecretStore,
    ) -> Result<super::CompletedRepositorySource> {
        self.write.completed_source(store, self.lease()).await
    }
    pub(crate) async fn check_completed_source(
        &self,
        original: Result<super::CompletedRepositorySource>,
        store: FileSecretStore,
    ) -> Result<()> {
        self.write
            .check_completed_source(original, store, self.lease())
            .await
    }
    pub(crate) fn release_native_wait_lease(&self) {
        self.lease.lock().unwrap().take();
    }
    pub(crate) fn restore_native_wait_lease(&self, guard: &GitlabCredentialGuard) {
        *self.lease.lock().unwrap() = Some(guard.lease());
    }
    pub(crate) async fn join_native_retirement(&self) -> Result<()> {
        self.write.join_native_retirement().await
    }
    pub(crate) fn began(&self) -> bool {
        self.write.state.lock().is_ok_and(|s| s.mutation.is_some())
    }
    pub(crate) fn indeterminate(&self) {
        if let Ok(state) = self.write.state.lock() {
            if let Some(mutation) = &state.mutation {
                let _ = mutation.completion().indeterminate();
            }
        }
    }
}

impl crate::Services {
    /// Conservative gate classification only; actual no-op/effect detection
    /// remains in the existing settings writer after placeholder/sibling checks.
    pub(crate) fn repository_settings_relevant(changes: &Value) -> bool {
        changes.as_array().is_some_and(|entries| {
            entries.iter().any(|entry| {
                entry
                    .get("path")
                    .and_then(Value::as_str)
                    .is_some_and(|path| path.starts_with("sourceControl.gitlab."))
            })
        })
    }

    pub(crate) fn prepare_gitlab_repository_settings(
        &self,
        changes: &Value,
        guard: Option<&GitlabCredentialGuard>,
    ) -> Result<Option<Arc<RepositorySettingsWrite>>> {
        if !Self::repository_settings_relevant(changes)
            || !self.gitlab_credential_gate.has_settings_boundary()
        {
            return Ok(None);
        }
        let guard = guard.ok_or_else(unavailable)?;
        let planned = self.settings_service().validate_update(changes)?;
        let registry = self.settings_registry.as_deref().ok_or_else(unavailable)?;
        let ordinary = planned
            .iter()
            .filter(|(def, _)| crate::settings_registry::KNOWN_PATHS.contains(&def.path))
            .map(|(def, value)| (def.path.into(), crate::settings::registry_value(def, value)))
            .collect::<Vec<_>>();
        let candidate = registry.preview(&ordinary)?;
        self.gitlab_credential_gate
            .prepare_settings(registry, &candidate, guard)
            .map(Some)
    }

    pub(crate) fn prepare_gitlab_repository_reset(
        &self,
        path: &str,
        guard: Option<&GitlabCredentialGuard>,
    ) -> Result<Option<Arc<RepositorySettingsWrite>>> {
        if !path.starts_with("sourceControl.gitlab.")
            || !self.gitlab_credential_gate.has_settings_boundary()
        {
            return Ok(None);
        }
        let guard = guard.ok_or_else(unavailable)?;
        let registry = self.settings_registry.as_deref().ok_or_else(unavailable)?;
        let def = crate::settings::find_definition(path).ok_or_else(unavailable)?;
        let changes = if def.sensitive {
            Vec::new()
        } else {
            vec![(path.into(), Value::Null)]
        };
        let candidate = registry.preview(&changes)?;
        self.gitlab_credential_gate
            .prepare_settings(registry, &candidate, guard)
            .map(Some)
    }

    /// Existing owners report the outcome of their complete original batch.
    /// An unknown or failed compensation never publishes usable metadata.
    pub(crate) async fn settle_gitlab_repository_settings(
        &self,
        write: Option<&RepositorySettingsWrite>,
        settled: bool,
        compensated: bool,
    ) {
        let Some(write) = write else {
            return;
        };
        if !settled {
            write.indeterminate();
            return;
        }
        if let Err(error) = self
            .finish_gitlab_repository_settings(write, compensated)
            .await
        {
            write.indeterminate();
            tracing::debug!(%error, "repository settings remain unverified after settlement");
        }
    }

    /// Boot initializer. Installation itself leaves the directory Unverified.
    /// No native provider or credential-reader is activated by this method.
    ///
    /// # Errors
    /// Returns an error when the original settings/store attachment or verified
    /// instance and account evidence is unavailable.
    pub async fn initialize_gitlab_repository_binding(&self) -> Result<()> {
        let guard = self.gitlab_credential_gate.lock().await;
        let registry = self.settings_registry.as_deref().ok_or_else(unavailable)?;
        self.gitlab_credential_gate.install_settings_boundary(
            registry,
            &self.secrets,
            &self.gitlab_secret_store,
            None,
        )?;
        self.owned_gitlab_repository_reconciliation(guard).await
    }

    /// Explicit cold test composition on the original paired settings and store.
    /// This is one-time installation, not a runtime rebind or production grant.
    ///
    /// # Errors
    /// Refuses mismatched descriptors, unavailable sources or repeated installation.
    #[doc(hidden)]
    #[cfg(any(test, feature = "repository-test-fixtures"))]
    pub async fn initialize_repository_test_fixture(
        &self,
        fixture: GitlabDescriptor,
    ) -> Result<()> {
        self.initialize_repository_test_fixtures(vec![fixture])
            .await
    }

    /// Install a bounded immutable set of exact test transports before startup.
    /// Ordinary initialization never supplies this private authority.
    ///
    /// # Errors
    /// Refuses empty/oversized or ambiguous sets and repeated installation.
    #[doc(hidden)]
    #[cfg(any(test, feature = "repository-test-fixtures"))]
    pub async fn initialize_repository_test_fixtures(
        &self,
        fixtures: Vec<GitlabDescriptor>,
    ) -> Result<()> {
        if fixtures.is_empty()
            || fixtures.len() > 8
            || fixtures.iter().enumerate().any(|(i, entry)| {
                fixtures[..i]
                    .iter()
                    .any(|prior| prior.instance() == entry.instance())
            })
        {
            return Err(unavailable());
        }
        let guard = self.gitlab_credential_gate.lock().await;
        let registry = self.settings_registry.as_deref().ok_or_else(unavailable)?;
        self.gitlab_credential_gate.install_settings_fixtures(
            registry,
            &self.secrets,
            &self.gitlab_secret_store,
            fixtures,
        )?;
        self.owned_gitlab_repository_reconciliation(guard).await
    }

    #[cfg(test)]
    pub(crate) async fn reconcile_gitlab_repository_binding(&self) -> Result<()> {
        let guard = self.gitlab_credential_gate.lock().await;
        self.owned_gitlab_repository_reconciliation(guard).await
    }

    /// Retain the original reconciliation before its first provider or storage
    /// await. Dropping the boot/request waiter cannot abandon native retirement.
    async fn owned_gitlab_repository_reconciliation(
        &self,
        guard: GitlabCredentialGuard,
    ) -> Result<()> {
        let mut operation = self.clone();
        operation.secrets = intent_core::request_scope::ProcessLocal::renew(
            &operation.secrets,
            Arc::new(
                self.secrets
                    .settled_operation(Arc::new(tokio::sync::Notify::new())),
            ),
        );
        let handle = self
            .settings_tasks
            .spawn_draining_with_current_caller(async move {
                let result = operation
                    .reconcile_gitlab_repository_binding_locked(guard)
                    .await;
                operation.secrets.finish_operation().await;
                result
            })
            .ok_or_else(|| Error::Internal("daemon is shutting down".into()))?;
        handle
            .await
            .map_err(|_| Error::Internal("repository reconciliation completion failed".into()))?
    }

    async fn reconcile_gitlab_repository_binding_locked(
        &self,
        guard: GitlabCredentialGuard,
    ) -> Result<()> {
        if let Some(reason) = self
            .secrets
            .forge_quarantine_reason(crate::settings::ForgeCredentialGroup::Gitlab)
        {
            tracing::warn!(
                %reason,
                "refusing quarantined GitLab credential during repository reconciliation"
            );
            return Ok(());
        }
        let registry = self.settings_registry.as_deref().ok_or_else(unavailable)?;
        let host = self.gitlab_credential_gate.stored_source_host(
            registry,
            &self.gitlab_secret_store,
            false,
            self.gitlab_api_base_uri.as_deref(),
        )?;
        let credential = intent_sourcecontrol::gitlab_auth::stored_credential(
            (*self.gitlab_secret_store).clone(),
        )
        .await
        .map_err(crate::pr_ops::map_sc_err)?;
        if credential == StoredCredential::None {
            return Ok(());
        }
        if credential.needs_refresh() {
            let write = self
                .gitlab_credential_gate
                .reserve(&host, RepositoryMutationKind::Refresh)
                .map_err(crate::pr_ops::map_sc_err)?;
            let client_id = intent_sourcecontrol::gitlab_auth::resolve_client_id(
                &registry
                    .snapshot()
                    .effective
                    .source_control
                    .gitlab
                    .oauth_client_id,
                &host,
            );
            let original_settings = registry.snapshot().effective.source_control.gitlab.clone();
            let egress_policy = self.egress_policy();
            let result = super::super::try_refresh(
                &host,
                client_id.as_deref(),
                (*self.gitlab_secret_store).clone(),
                &self.secrets,
                &guard,
                write.clone(),
                &egress_policy,
            )
            .await;
            // Persistence timeout is distinct from completion: join its exact
            // worker before releasing the last physical credential lease.
            self.secrets.finish_operation().await;
            let persisted = load_material((*self.gitlab_secret_store).clone(), guard.lease()).await;
            let completion = if let Some(write) = &write {
                if write.native_retirement_pending() {
                    drop(guard);
                    let joined = write.join_native_retirement().await;
                    let guard = self.gitlab_credential_gate.lock().await;
                    (joined, guard)
                } else {
                    (Ok(()), guard)
                }
            } else {
                (Ok(()), guard)
            };
            let (joined, guard) = completion;
            return match result {
                Ok(()) => {
                    joined?;
                    if let Some(write) = write {
                        let persisted = persisted.map_err(|_| unavailable())?;
                        let after =
                            load_material((*self.gitlab_secret_store).clone(), guard.lease())
                                .await
                                .map_err(|_| unavailable())?;
                        if registry.snapshot().effective.source_control.gitlab != original_settings
                            || persisted.fingerprint(&write.owner.evidence)
                                != after.fingerprint(&write.owner.evidence)
                        {
                            return Err(unavailable());
                        }
                        write.confirm_publication(true);
                        if !self
                            .gitlab_credential_gate
                            .original_source_current(
                                &host,
                                &self.gitlab_secret_store,
                                &guard,
                                after.access().ok(),
                            )
                            .await?
                        {
                            return Err(unavailable());
                        }
                    }
                    Ok(())
                }
                Err(super::super::RefreshFailure::Local(error)) => {
                    Err(crate::pr_ops::map_sc_err(error))
                }
                Err(super::super::RefreshFailure::Persistence(error)) => Err(error),
                Err(_) => {
                    joined?;
                    Err(unavailable())
                }
            };
        }
        let write = self
            .gitlab_credential_gate
            .reserve(&host, RepositoryMutationKind::Replace)
            .map_err(crate::pr_ops::map_sc_err)?
            .ok_or_else(unavailable)?;
        let lease = guard.lease();
        self.verify_stored_repository_account(&host, &write, None, lease, Some(guard))
            .await
    }

    /// Run after the existing full batch (or settled compensation), outside the
    /// revision gate. Failure never rewrites/deletes credentials or invents Ready.
    pub(crate) async fn finish_gitlab_repository_settings(
        &self,
        write: &RepositorySettingsWrite,
        compensated: bool,
    ) -> Result<()> {
        if !write.began() {
            return Ok(());
        }
        let registry = self.settings_registry.as_deref().ok_or_else(unavailable)?;
        let current = registry.snapshot().effective.source_control.gitlab.clone();
        let settings = write.write.owner.settings.get().ok_or_else(unavailable)?;
        // An empty original paired source needs no approved HTTP transport or
        // account adoption. Settle only the actual batch and all three absent
        // credential slots; partial/unknown storage must stay unavailable.
        let owner = self
            .gitlab_credential_gate
            .repository
            .get()
            .ok_or_else(unavailable)?;
        if !Arc::ptr_eq(owner, &write.write.owner)
            || settings.source.as_deref() != Some(self.gitlab_secret_store.path())
            || *settings.config.lock().map_err(|_| unavailable())? != current
            || current
                != if compensated {
                    write.original.clone()
                } else {
                    write.desired.clone()
                }
        {
            return Err(unavailable());
        }
        let store = settings.store.clone().ok_or_else(unavailable)?;
        let material = load_material(store, write.lease())
            .await
            .map_err(|_| unavailable())?;
        if registry.snapshot().effective.source_control.gitlab != current
            || *settings.config.lock().map_err(|_| unavailable())? != current
        {
            return Err(unavailable());
        }
        if material.is_absent() {
            write.write.begin().map_err(crate::pr_ops::map_sc_err)?;
            write
                .write
                .complete_settings(SettledCredentialState::Disconnected)?;
            return Ok(());
        }
        if !compensated
            && current == write.desired
            && write.original != write.desired
            && material.is_complete()
            && !write
                .secret_changed
                .load(std::sync::atomic::Ordering::Acquire)
        {
            // The full original batch returned normally and changed metadata
            // only. Retained bytes are NOT evidence for the new descriptor.
            // Quarantine every stored-source consumer before releasing this
            // matching Replace owner; unknown/partial effects stay active.
            write.write.begin().map_err(crate::pr_ops::map_sc_err)?;
            *settings
                .source_descriptor
                .lock()
                .map_err(|_| unavailable())? = None;
            write
                .write
                .complete_settings(SettledCredentialState::Unverified)?;
            return Ok(());
        }
        let restored_source = compensated
            && current == write.original
            && write.original_source.as_ref()
                == approved_descriptor(&current, &settings.fixtures).as_ref()
            && write.original_source.is_some();
        let allow_new = restored_source
            || (!compensated
                && current == write.desired
                && write
                    .secret_changed
                    .load(std::sync::atomic::Ordering::Acquire));
        let host = self.gitlab_credential_gate.stored_source_host(
            registry,
            &self.gitlab_secret_store,
            allow_new,
            self.gitlab_api_base_uri.as_deref(),
        )?;
        self.verify_stored_repository_account(
            &host,
            &write.write,
            Some(compensated),
            write.lease(),
            None,
        )
        .await
    }

    async fn verify_stored_repository_account(
        &self,
        host: &GitlabHost,
        write: &RepositoryWrite,
        compensated: Option<bool>,
        lease: PersistenceLease,
        reconciliation_guard: Option<GitlabCredentialGuard>,
    ) -> Result<()> {
        let registry = self.settings_registry.as_deref().ok_or_else(unavailable)?;
        let snapshot = registry.snapshot();
        let settings = write.owner.settings.get().ok_or_else(unavailable)?;
        let store = settings.store.clone().ok_or_else(unavailable)?;
        let material = load_material(store.clone(), lease.clone())
            .await
            .map_err(|_| unavailable())?;
        let token = match material.access() {
            Ok(token) => token.trim(),
            Err(super::RepositoryCredentialError::Missing) if material.is_absent() => {
                if compensated.is_some() {
                    write.begin().map_err(crate::pr_ops::map_sc_err)?;
                    write.complete_settings(SettledCredentialState::Disconnected)?;
                }
                return Ok(());
            }
            Err(_) => return Err(unavailable()),
        };
        let fingerprint = material.fingerprint(&write.owner.evidence);
        let egress_policy = self.egress_policy();
        let user = intent_sourcecontrol::gitlab_auth::validate_pat_with_egress(
            host,
            token,
            &egress_policy,
        )
        .await
        .map_err(crate::pr_ops::map_sc_err)?;
        let after = load_material(store.clone(), lease)
            .await
            .map_err(|_| unavailable())?;
        if snapshot.effective.source_control.gitlab
            != registry.snapshot().effective.source_control.gitlab
            || after.fingerprint(&write.owner.evidence) != fingerprint
        {
            return Err(unavailable());
        }
        let settings = write.owner.settings.get().ok_or_else(unavailable)?;
        let descriptor = approved_descriptor(
            &snapshot.effective.source_control.gitlab,
            &settings.fixtures,
        )
        .ok_or_else(unavailable)?;
        let account = VerifiedRepositoryAccount::from_verified_user(
            descriptor.clone(),
            user.id,
            RepositoryCredentialSource::GitlabSecretSlot,
        )
        .map_err(|_| unavailable())?;
        write.verified_user(Some(user));
        write.begin().map_err(crate::pr_ops::map_sc_err)?;
        // Verification failure above still cancels an unstarted reservation.
        // After beginning, retain the exact evidence across the native join and
        // refuse any changed source before publishing its original completion.
        let _reconciliation_guard = if let Some(guard) = reconciliation_guard {
            if write.native_retirement_pending() {
                drop(guard);
                write.join_native_retirement().await?;
                let guard = self.gitlab_credential_gate.lock().await;
                let current = load_material(store, guard.lease())
                    .await
                    .map_err(|_| unavailable())?;
                if registry.snapshot().effective.source_control.gitlab
                    != snapshot.effective.source_control.gitlab
                    || current.fingerprint(&write.owner.evidence) != fingerprint
                {
                    return Err(unavailable());
                }
                Some(guard)
            } else {
                Some(guard)
            }
        } else {
            None
        };
        let binding = write
            .complete_settings(if compensated == Some(true) {
                SettledCredentialState::Compensated(account)
            } else {
                SettledCredentialState::Verified(account)
            })?
            .ok_or_else(unavailable)?;
        write
            .owner
            .publish_source(&binding, &descriptor, fingerprint)
            .map_err(|_| unavailable())?;
        if let super::ChildChoice::Known(enabled) =
            write.state.lock().map_err(|_| unavailable())?.child_choice
        {
            write
                .owner
                .directory
                .restore_child_policy(&binding, enabled)
                .map_err(|_| unavailable())?;
        }
        *settings
            .source_descriptor
            .lock()
            .map_err(|_| unavailable())? = Some(descriptor);
        Ok(())
    }
}

impl RepositoryWrite {
    pub(super) fn check_connect_config(
        &self,
    ) -> std::result::Result<(), super::RepositoryCredentialError> {
        if let Some(connect) = &self.connect {
            let settings = self
                .owner
                .settings
                .get()
                .ok_or(super::RepositoryCredentialError::Unverified)?;
            if *settings
                .config
                .lock()
                .map_err(|_| super::RepositoryCredentialError::Indeterminate)?
                != connect.original
            {
                return Err(super::RepositoryCredentialError::BoundaryMismatch);
            }
        }
        Ok(())
    }

    pub(in crate::source_control_auth_ops) fn check_prepared_connect(&self) -> Result<()> {
        self.check_connect_config().map_err(|_| unavailable())?;
        let state = self.state.lock().map_err(|_| unavailable())?;
        state
            .reservation
            .as_ref()
            .ok_or_else(unavailable)?
            .check_current()
            .map_err(|_| unavailable())
    }

    pub(in crate::source_control_auth_ops) fn publish_connect(
        &self,
        registry: &SettingsRegistry,
    ) -> Result<()> {
        let Some(connect) = &self.connect else {
            return Err(unavailable());
        };
        self.check_connect_config().map_err(|_| unavailable())?;
        if registry.snapshot().effective.source_control.gitlab != connect.original {
            return Err(unavailable());
        }
        if !connect.changes.is_empty() {
            registry.apply_with_repository_write(&connect.changes, None, Some(self))?;
        }
        if registry.snapshot().effective.source_control.gitlab != connect.desired {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(in crate::source_control_auth_ops) fn has_prepared_connect(&self) -> bool {
        self.connect.is_some()
    }

    fn complete_settings(
        &self,
        outcome: SettledCredentialState,
    ) -> Result<Option<crate::repository_credentials::RepositoryConnectionBinding>> {
        let state = self.state.lock().map_err(|_| unavailable())?;
        state
            .mutation
            .as_ref()
            .ok_or_else(unavailable)?
            .completion()
            .complete(outcome)
            .map_err(|_| unavailable())
    }
}

#[cfg(test)]
mod tests;
