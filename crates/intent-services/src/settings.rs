//! BE-owned settings store + `settings.*` business logic (§9.8, PROTOCOL §5.12).
//!
//! Owns the [`SettingDefinition`] schema (groups A + B of §9.8), type/enum/
//! min/max validation, and the redaction rule for **sensitive** settings.
//! Non-secret **TOML-backed** values (the [`KNOWN_PATHS`] catalog subset) are
//! read from and written to the layered [`SettingsRegistry`] (`config.toml`);
//! the remaining non-secret keys (SQLite-backed machine-state blobs such as
//! `workspace.changeHistory` / `permissions.rules`) persist in the `settings`
//! table (`intent-store`). Sensitive values (`mcp.servers`,
//! `server.auth.token`, `sourceControl.github.token`, `linear.token`,
//! `accounts.sentry.token`) live in the file-backed secrets
//! store (`~/intent/.secrets.json`, via [`intent_core::FileSecretStore`])
//! behind the [`SecretStore`] seam and are **never** returned in plaintext
//! over the wire — list/get redact them to presence/placeholder only, and
//! `server.auth.token` is read-only. `workspace.sshKeyPath` is a plain
//! non-secret **path** setting (the real secret is the key file on disk); the
//! FE `git`-env consumer must read the value back verbatim.
//!
//! Internal readers of TOML-backed keys (e.g. [`branch_prefix`],
//! [`max_concurrent_agents`]) consume the effective typed [`SettingsFile`]
//! from the registry snapshot (`Services::effective_settings`); the `SQLite`
//! `settings` table only persists the machine-state blobs. Retired keys
//! (`model.workspaceOverrides`, monorepo#1000) have no catalog entry:
//! writes to this path fail as unknown settings. Boot-only compatibility
//! strips legacy config values and [`cleanup_retired_settings`] deletes stale
//! rows without restoring a writable setting.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use intent_core::settings_file::SettingsFile;
use intent_core::{Error, Result};
use serde_json::{json, Map, Value};
use tokio::sync::watch;
use tokio::time::timeout;

use intent_store::Store;

use crate::source_control_auth_ops::repository_owner::{
    GitlabCredentialGate, RepositorySettingsWrite,
};

use crate::settings_registry::{SettingOrigin, SettingsRegistry, KNOWN_PATHS};

/// Placeholder returned for a sensitive setting that **has** a stored value, so
/// the wire conveys presence without ever leaking the plaintext (§9.8).
pub(crate) const REDACTED_PLACEHOLDER: &str = "********";

/// The retired per-workspace model override path (monorepo#1000). No catalog
/// entry remains: `settings.get`/`settings.reset`/`settings.update` reject it
/// as unknown. This terminal-state shim only names the stale `SQLite` row
/// that [`cleanup_retired_settings`] deletes on boot. Legacy config parsing
/// and stripping remain supported independently of settings writes.
pub(crate) const RETIRED_WORKSPACE_OVERRIDES_PATH: &str = "model.workspaceOverrides";

/// The retired `CoW` workspace-checkout preference. Local-repository creates
/// always provision a linked worktree; `CoW` is used only to hydrate from the
/// repo cache. No catalog entry remains: `settings.get`/`settings.reset`
/// reject it as unknown, old clients still writing it via `settings.update`
/// are tolerated-and-ignored, [`cleanup_retired_settings`] deletes its stale
/// `SQLite` row on boot, and the config.toml key is stripped as a legacy key.
pub(crate) const RETIRED_COW_ISOLATION_PATH: &str = "workspace.cowIsolation";

/// The retired `backgroundAgents.*` paths, renamed to `quickActions.*`
/// (monorepo#1729). No catalog entry remains: `settings.get`/`settings.reset`
/// reject them as unknown, but old clients still writing them via
/// `settings.update` are tolerated-and-ignored rather than failing the whole
/// batch. A stored `config.toml` `[backgroundAgents]` table is carried over to
/// the new keys once by [`migrate_quick_action_settings`].
pub(crate) const RETIRED_BACKGROUND_AGENT_PATHS: &[&str] = &[
    "backgroundAgents.defaultModel",
    "backgroundAgents.typeOverrides",
    "backgroundAgents.providerSettings",
];

/// The deprecated legacy default-provider path. Unlike the retired paths
/// above it keeps a (read-only) catalog entry during the deprecation window,
/// so `settings.get`/`settings.list` stay answerable — but writes via
/// `settings.update` are tolerated-and-ignored so a client can never recreate
/// the key after [`migrate_active_provider_setting`] removed it from
/// `config.toml`.
pub(crate) const DEPRECATED_ACTIVE_PROVIDER_PATH: &str = "providers.active";

/// The shared quick action model and effort, superseded by the per-action
/// `quickActions.typeOverrides` / `typeReasoningEffortOverrides`. Like
/// `providers.active` they keep a read-only catalog entry during the
/// deprecation window (released clients read them from `settings.list` and
/// write them in every quick action batch), `settings.update` tolerates and
/// ignores writes, and [`migrate_quick_action_shared_default`] folds a stored
/// value into each action once at boot. The one-shot chain never reads them.
pub(crate) const DEPRECATED_QUICK_ACTION_SHARED_PATHS: &[&str] = &[
    "quickActions.defaultModel",
    "quickActions.defaultReasoningEffort",
];

/// Settings path of the user-editable transcription vocabulary (§5.12).
pub(crate) const VOICE_VOCABULARY_PATH: &str = "voice.vocabulary";

/// The secret-store siblings a forge token written / reset through the
/// generic `settings.*` path must take with it, so the stored credential is
/// classified by what the user just did rather than by what a device flow
/// left behind: a `sourceControl.gitlab.token` written this way is a PAT (no
/// refresh token / expiry — the auth-status probe must never refresh or
/// disconnect over it with a stale grant), and a `sourceControl.github.token`
/// written this way is `method: "pat"` (no device-flow marker). Other secrets
/// have no siblings.
pub(crate) fn forge_token_secret_siblings(path: &str) -> &'static [&'static str] {
    if path == intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT {
        &[
            intent_sourcecontrol::gitlab_token::REFRESH_SECRET_ACCOUNT,
            intent_sourcecontrol::gitlab_token::EXPIRES_AT_SECRET_ACCOUNT,
        ]
    } else if path == crate::github_auth_ops::SECRET_ACCOUNT {
        &[crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT]
    } else {
        &[]
    }
}

/// Forge credential groups whose token and sibling metadata must move together.
/// When a secret-store mutation on any account in a group times out or leaves a
/// partial rollback, the group enters quarantine until every in-flight mutation
/// settles and an explicit write/revoke reconciles the group cleanly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum ForgeCredentialGroup {
    Github,
    Gitlab,
}

impl ForgeCredentialGroup {
    pub(crate) fn for_account(account: &str) -> Option<Self> {
        if account == intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT
            || account == intent_sourcecontrol::gitlab_token::REFRESH_SECRET_ACCOUNT
            || account == intent_sourcecontrol::gitlab_token::EXPIRES_AT_SECRET_ACCOUNT
        {
            Some(Self::Gitlab)
        } else if account == crate::github_auth_ops::SECRET_ACCOUNT
            || account == crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT
        {
            Some(Self::Github)
        } else {
            None
        }
    }

    pub(crate) fn accounts(self) -> &'static [&'static str] {
        match self {
            Self::Github => &[
                crate::github_auth_ops::SECRET_ACCOUNT,
                crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT,
            ],
            Self::Gitlab => &[
                intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT,
                intent_sourcecontrol::gitlab_token::REFRESH_SECRET_ACCOUNT,
                intent_sourcecontrol::gitlab_token::EXPIRES_AT_SECRET_ACCOUNT,
            ],
        }
    }
}

#[derive(Default)]
struct ForgeQuarantineState {
    generation: u64,
    reason: Option<String>,
}

/// Wrapper returned by [`crate::Services::secret_source`] so leaf-crate forge
/// token resolvers never read a quarantined forge credential directly out of
/// the backing store while non-forge accounts remain unaffected.
pub(crate) struct QuarantinedForgeSecretStore {
    inner: intent_core::SharedSecretStore,
    secrets: AsyncSecretStore,
}

impl QuarantinedForgeSecretStore {
    pub(crate) fn new(inner: intent_core::SharedSecretStore, secrets: AsyncSecretStore) -> Self {
        Self { inner, secrets }
    }
}

impl SecretStore for QuarantinedForgeSecretStore {
    fn load(&self, account: &str) -> Result<Option<String>> {
        if let Some(group) = ForgeCredentialGroup::for_account(account) {
            if let Some(reason) = self.secrets.forge_quarantine_reason(group) {
                return Err(Error::Internal(format!(
                    "forge credential quarantined: {reason}"
                )));
            }
        }
        self.inner.load(account)
    }

    fn store(&self, account: &str, value: &str) -> Result<()> {
        self.inner.store(account, value)
    }

    fn delete(&self, account: &str) -> Result<()> {
        self.inner.delete(account)
    }

    fn restore_if_unchanged(
        &self,
        guard: &str,
        written: &[&str],
        restore: &[(&str, Option<&str>)],
    ) -> Result<bool> {
        self.inner.restore_if_unchanged(guard, written, restore)
    }

    fn allows_host_credentials(&self) -> bool {
        self.inner.allows_host_credentials()
    }

    fn quarantine_reason(&self, account: &str) -> Option<String> {
        ForgeCredentialGroup::for_account(account)
            .and_then(|group| self.secrets.forge_quarantine_reason(group))
    }
}

/// Wraps a [`intent_sourcecontrol::gitlab_auth::GitlabWriteObserver`] so
/// `mutate_forge_group` knows whether `before_write()` passed and physical
/// store mutations may have started. A pre-write refusal (for example a stale
/// reservation losing to a newer writer) leaves `started` false and never
/// quarantines the winning credential.
struct QuarantineTrackingObserver {
    inner: Arc<dyn intent_sourcecontrol::gitlab_auth::GitlabWriteObserver>,
    started: Arc<std::sync::atomic::AtomicBool>,
}

impl QuarantineTrackingObserver {
    fn wrap(
        inner: Arc<dyn intent_sourcecontrol::gitlab_auth::GitlabWriteObserver>,
    ) -> (
        Arc<std::sync::atomic::AtomicBool>,
        Arc<dyn intent_sourcecontrol::gitlab_auth::GitlabWriteObserver>,
    ) {
        let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let wrapped: Arc<dyn intent_sourcecontrol::gitlab_auth::GitlabWriteObserver> =
            Arc::new(Self {
                inner,
                started: started.clone(),
            });
        (started, wrapped)
    }
}

impl intent_sourcecontrol::gitlab_auth::GitlabWriteObserver for QuarantineTrackingObserver {
    fn before_write(&self) -> intent_sourcecontrol::Result<()> {
        self.inner.before_write()?;
        self.started
            .store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    fn verified_user(&self, user: Option<intent_sourcecontrol::GitlabUser>) {
        self.inner.verified_user(user);
    }

    fn persisted_credential(&self, access: &str, refresh: Option<&str>, expires_at: Option<u64>) {
        self.inner.persisted_credential(access, refresh, expires_at);
    }

    fn settled(&self, outcome: intent_sourcecontrol::gitlab_auth::GitlabWriteOutcome) {
        self.inner.settled(outcome);
    }
}

/// Abstraction over secret persistence (the sensitive-setting analog of the
/// transport's `TokenStore`), defined in `intent-core` so leaf crates can take
/// the tenant's store. Production uses the file-backed
/// [`intent_core::FileSecretStore`]; tests inject [`InMemorySecretStore`] so
/// they never touch the real secrets file.
pub use intent_core::SecretStore;

pub use intent_core::InMemorySecretStore;

/// Default bounded wait for a secret **read** before the caller gives up and the
/// setting is reported as unset. A stuck backing store (historically, a
/// pending macOS keychain auth prompt) would otherwise block the caller — and
/// an entire tokio worker — indefinitely.
const DEFAULT_LOAD_TIMEOUT: Duration = Duration::from_secs(3);
/// Default bounded wait for a secret **write** (`store` / `delete`). Longer
/// than the read budget so a slow disk never spuriously fails a persist; still
/// must not block the runtime forever.
const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a load result (present or absent) is served from the in-process
/// cache before the next call re-consults the backing store. Keeps
/// `settings.list` cheap on the FE mount path without turning secret changes
/// into a long propagation window.
const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(60);
/// Rate-limit window per account for the `secret-store load timed out` warning
/// so a wedged backing store doesn't drown the daemon log.
const DEFAULT_WARN_INTERVAL: Duration = Duration::from_secs(60);
/// Cap on how long a compensating write waits for a timed-out `store` /
/// `delete` on the same account to finish ([`AsyncSecretStore::settle_detached`]).
/// Three write budgets: long enough for a slow disk or a keychain prompt that
/// is answered promptly, short enough that a wedged backing store cannot hold
/// that credential's settings/forge gates indefinitely. Past the
/// cap the credential state is unknown and the caller must not blind-restore.
const DEFAULT_SETTLE_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(test)]
type MutationHook<T> = Arc<Mutex<Option<Box<dyn FnOnce() -> T + Send>>>>;

/// Async, single-flight, TTL-cached wrapper around a synchronous [`SecretStore`]
/// so blocking secret-store calls (file I/O) never wedge
/// the tokio runtime. Every backing call runs on the blocking pool via
/// [`tokio::task::spawn_blocking`]; reads are bounded by a short timeout and
/// coalesced per account via single-flight so a hung backing store occupies at
/// most one blocking-pool thread total (not one per request). Cache entries are
/// invalidated on successful writes and expire on TTL.
#[derive(Clone)]
pub struct AsyncSecretStore {
    paired_gitlab: Option<intent_core::FileSecretStore>,
    repository_gate: Arc<OnceLock<GitlabCredentialGate>>,
    repository_write: Option<Arc<RepositorySettingsWrite>>,
    inner: Arc<dyn SecretStore>,
    state: Arc<Mutex<AsyncState>>,
    mutation_tasks: Arc<crate::delivery_tasks::DeliveryTasks>,
    mutation_owner: Option<u64>,
    mutation_timeout: Option<Arc<tokio::sync::Notify>>,
    #[cfg(test)]
    before_mutation_admission: MutationHook<()>,
    #[cfg(test)]
    completion_start: Arc<Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
    #[cfg(test)]
    pending_polled: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    #[cfg(test)]
    pub(crate) panic_mutation_caller: Arc<Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
    #[cfg(test)]
    pub(crate) before_github_persistence: MutationHook<Result<()>>,
    #[cfg(test)]
    pub(crate) github_poll_worker_failed: Arc<tokio::sync::Notify>,
    #[cfg(test)]
    pub(crate) github_poll_sleep_pending: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    #[cfg(test)]
    pub(crate) before_gitlab_persistence: MutationHook<Result<()>>,
    #[cfg(test)]
    pub(crate) gitlab_poll_worker_failed: Arc<tokio::sync::Notify>,
    #[cfg(test)]
    pub(crate) writer_drain_pending: Arc<Mutex<Option<tokio::sync::oneshot::Sender<&'static str>>>>,
    /// Shared by settings, revoke and the device flow's persistence lease.
    /// A ledger may compensate only the generation it wrote, under this lock.
    github_mutation: Arc<tokio::sync::Mutex<u64>>,
    #[cfg(test)]
    github_lock_pending: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    load_timeout: Duration,
    write_timeout: Duration,
    cache_ttl: Duration,
    warn_interval: Duration,
    settle_timeout: Duration,
}

/// Per-account async state: cached values (with expiry) and in-flight load
/// registrations, plus rate-limit bookkeeping for the timeout warning and a
/// monotonic counter used by the generation guard in [`AsyncSecretStore::spawn_load`].
struct AsyncState {
    entries: HashMap<String, Entry>,
    last_warn: HashMap<String, Instant>,
    /// Monotonic counter dispensing a unique `load_id` per in-flight load, so a
    /// delayed `spawn_blocking` result can tell whether it still owns the slot.
    next_load_id: u64,
    /// Writes / deletes whose caller timed out. A `spawn_blocking` task cannot
    /// be cancelled, so the mutation may still land; the handles are kept so
    /// [`AsyncSecretStore::settle_detached`] can wait for them before a
    /// compensating write touches the same account.
    mutations: Vec<Arc<SecretMutation>>,
    next_mutation: u64,
    next_owner: u64,
    /// Generation-tracked quarantine per forge credential group. A timed-out or
    /// partially failed mutation quarantines the group so auth classification
    /// refuses to trust partial state until an explicit reconciliation settles
    /// all detached writes and completes cleanly.
    forge_quarantine: HashMap<ForgeCredentialGroup, ForgeQuarantineState>,
}

/// Results remain attached to the originating operation until it acknowledges
/// them. Serialization observers never consume that operation's receipt.
struct SecretMutation {
    id: u64,
    owner: Option<u64>,
    account: String,
    state: tokio::sync::Mutex<MutationState>,
    timed_out: std::sync::atomic::AtomicBool,
    finalized: std::sync::atomic::AtomicBool,
    settling: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    after_capture: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

enum MutationState {
    Unstarted(Option<Box<dyn FnOnce() -> Result<()> + Send>>),
    Pending(tokio::task::JoinHandle<Result<()>>),
    Captured(Result<()>),
    Finalized {
        result: Option<Result<()>>,
        outcome: std::result::Result<(), String>,
    },
}

#[cfg(test)]
#[path = "settings_shutdown_tests.rs"]
mod shutdown_tests;

struct SettlementObserver<'a>(&'a std::sync::atomic::AtomicUsize);
impl Drop for SettlementObserver<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// One per-account cache slot: either an in-flight load that later resolvers
/// can wait on, or a resolved value valid until `expires_at`.
enum Entry {
    /// A blocking load is in progress. `rx` receives `Some(result)` when the
    /// `spawn_blocking` task finishes; `started_at` lets late waiters shrink their
    /// remaining budget so the effective wait per caller stays bounded.
    /// `load_id` uniquely tags this in-flight load so a delayed completion can
    /// detect an intervening store/delete/newer load and refuse to clobber the
    /// fresher slot.
    InFlight {
        rx: watch::Receiver<Option<Result<Option<String>>>>,
        started_at: Instant,
        load_id: u64,
    },
    /// A resolved value cached in-process; served without touching the keychain
    /// until `expires_at`. Only successful loads (`Ok`) are cached; errors never
    /// cache so the next call re-attempts the backing store.
    Cached {
        value: Option<String>,
        expires_at: Instant,
    },
}

impl AsyncSecretStore {
    /// The synchronous store this wrapper fronts: what a leaf-crate reader
    /// (source control, Linear, voice) loads from on the blocking pool, so it
    /// sees exactly the secrets this `Services` owns (the host file on desktop,
    /// the tenant's store in the orchestrator).
    #[must_use]
    pub fn backing_store(&self) -> intent_core::SharedSecretStore {
        self.inner.clone()
    }

    /// Wrap `inner` with the production timeout/TTL defaults (stretched by
    /// `INTENTD_TEST_TIMEOUT_MULTIPLIER` when exported by a test or CI runner).
    pub(crate) fn new(inner: Arc<dyn SecretStore>) -> Self {
        let mut store = Self::with_timings(
            inner,
            intent_core::secret_store_timeout(DEFAULT_LOAD_TIMEOUT),
            intent_core::secret_store_timeout(DEFAULT_WRITE_TIMEOUT),
            DEFAULT_CACHE_TTL,
            DEFAULT_WARN_INTERVAL,
        );
        store.settle_timeout = intent_core::secret_store_timeout(DEFAULT_SETTLE_TIMEOUT);
        store
    }

    /// Wrap `inner` with explicit timings — used by tests to compress the
    /// timeout / TTL windows so a full round-trip fits in a test budget.
    pub(crate) fn with_timings(
        inner: Arc<dyn SecretStore>,
        load_timeout: Duration,
        write_timeout: Duration,
        cache_ttl: Duration,
        warn_interval: Duration,
    ) -> Self {
        Self {
            paired_gitlab: None,
            repository_gate: Arc::new(OnceLock::new()),
            repository_write: None,
            inner,
            state: Arc::new(Mutex::new(AsyncState {
                entries: HashMap::new(),
                last_warn: HashMap::new(),
                next_load_id: 0,
                mutations: Vec::new(),
                next_mutation: 0,
                next_owner: 0,
                forge_quarantine: HashMap::new(),
            })),
            mutation_tasks: Arc::new(crate::delivery_tasks::DeliveryTasks::default()),
            mutation_owner: None,
            mutation_timeout: None,
            #[cfg(test)]
            before_mutation_admission: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            completion_start: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            pending_polled: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            panic_mutation_caller: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            before_github_persistence: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            github_poll_worker_failed: Arc::new(tokio::sync::Notify::new()),
            #[cfg(test)]
            github_poll_sleep_pending: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            before_gitlab_persistence: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            gitlab_poll_worker_failed: Arc::new(tokio::sync::Notify::new()),
            #[cfg(test)]
            writer_drain_pending: Arc::new(Mutex::new(None)),
            github_mutation: Arc::new(tokio::sync::Mutex::new(0)),
            #[cfg(test)]
            github_lock_pending: Arc::new(Mutex::new(None)),
            load_timeout,
            write_timeout,
            cache_ttl,
            warn_interval,
            settle_timeout: DEFAULT_SETTLE_TIMEOUT,
        }
    }

    /// Acquire token + provenance ownership, settling detached settings writes
    /// before another mutation. Device persistence retains an owned guard in
    /// its blocking write lease; waiting for that lease is bounded too.
    pub(crate) async fn github_mutation(&self) -> Result<tokio::sync::OwnedMutexGuard<u64>> {
        let acquire = self.github_mutation.clone().lock_owned();
        #[cfg(test)]
        let acquire = {
            let mut acquire = Box::pin(acquire);
            std::future::poll_fn(move |cx| {
                use std::future::Future;
                let result = acquire.as_mut().poll(cx);
                if result.is_pending() {
                    let signal = self.github_lock_pending.lock().unwrap().take();
                    if let Some(signal) = signal {
                        let _ = signal.send(());
                    }
                }
                result
            })
        };
        let guard = timeout(self.settle_timeout, acquire).await.map_err(|_| {
            Error::Internal(
                "GitHub credential mutation is still running; credential state is unknown".into(),
            )
        })?;
        for account in [
            crate::github_auth_ops::SECRET_ACCOUNT,
            crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT,
        ] {
            self.settle_detached(account).await?;
            // The device engine persists through FileSecretStore under its
            // lease, outside this wrapper. Discard cached/in-flight snapshots
            // before a new owner or finalizer observes that completed write.
            self.state.lock().unwrap().entries.remove(account);
        }
        Ok(guard)
    }

    /// Explicit common backing-file construction. Generic store injection does
    /// not establish this provenance even if its values happen to match.
    pub(crate) fn paired_gitlab(store: intent_core::FileSecretStore) -> Self {
        let mut wrapper = Self::new(Arc::new(store.clone()));
        wrapper.paired_gitlab = Some(store);
        wrapper
    }

    /// The paired GitLab source this wrapper was built over, with its
    /// backend (a file, or an orchestrator tenant's rows).
    pub(crate) fn paired_gitlab_source(&self) -> Result<intent_core::FileSecretStore> {
        self.paired_gitlab
            .clone()
            .ok_or_else(|| Error::Internal("original paired GitLab source unavailable".into()))
    }

    pub(crate) fn is_paired_gitlab_store(&self, store: &intent_core::FileSecretStore) -> bool {
        self.paired_gitlab
            .as_ref()
            .is_some_and(|paired| paired.path() == store.path())
    }

    pub(crate) fn install_repository_boundary(&self, gate: GitlabCredentialGate) -> Result<()> {
        self.repository_gate
            .set(gate)
            .map_err(|_| Error::Internal("repository secret boundary already installed".into()))
    }

    pub(crate) fn with_repository_write(&self, write: Arc<RepositorySettingsWrite>) -> Self {
        let mut operation = self.clone();
        operation.repository_write = Some(write);
        operation
    }

    fn check_repository_write(&self, account: &str) -> Result<()> {
        if account == intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT
            || forge_token_secret_siblings(intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT)
                .contains(&account)
        {
            if let Some(gate) = self.repository_gate.get() {
                gate.check_settings_secret(self.repository_write.as_deref())?;
            }
        }
        Ok(())
    }

    /// Mark a forge credential group as quarantined (bumping its generation and
    /// dropping cached entries for every account in the group).
    pub(crate) fn quarantine_forge_credential(
        &self,
        group: ForgeCredentialGroup,
        reason: impl Into<String>,
    ) -> u64 {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = state.forge_quarantine.entry(group).or_default();
        entry.generation += 1;
        entry.reason = Some(reason.into());
        let generation = entry.generation;
        for account in group.accounts() {
            state.entries.remove(*account);
        }
        generation
    }

    pub(crate) fn forge_quarantine_reason(&self, group: ForgeCredentialGroup) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .forge_quarantine
            .get(&group)
            .and_then(|entry| entry.reason.clone())
    }

    pub(crate) fn is_forge_quarantined(&self, group: ForgeCredentialGroup) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .forge_quarantine
            .get(&group)
            .is_some_and(|entry| entry.reason.is_some())
    }

    pub(crate) fn forge_quarantine_generation(&self, group: ForgeCredentialGroup) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .forge_quarantine
            .get(&group)
            .map_or(0, |entry| entry.generation)
    }

    /// Clear quarantine for `group` only while its generation still matches
    /// `expected_generation` and no timed-out mutation for the group remains
    /// unsettled.
    pub(crate) fn clear_forge_quarantine_if_generation(
        &self,
        group: ForgeCredentialGroup,
        expected_generation: u64,
    ) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let has_unsettled = state.mutations.iter().any(|record| {
            ForgeCredentialGroup::for_account(&record.account) == Some(group)
                && record.timed_out.load(std::sync::atomic::Ordering::SeqCst)
                && !record.finalized.load(std::sync::atomic::Ordering::SeqCst)
        });
        if has_unsettled {
            return false;
        }
        let Some(entry) = state.forge_quarantine.get_mut(&group) else {
            return false;
        };
        if entry.generation != expected_generation || entry.reason.is_none() {
            return false;
        }
        entry.reason = None;
        entry.generation += 1;
        true
    }

    /// Settle every detached mutation across all accounts of `group` before a
    /// reconciling write or revoke touches the group.
    pub(crate) async fn settle_forge_group(&self, group: ForgeCredentialGroup) -> Result<bool> {
        let mut observed = false;
        for account in group.accounts() {
            observed |= self.settle_detached(account).await?;
        }
        Ok(observed)
    }

    /// Override the [`settle_detached`](Self::settle_detached) cap so a test can
    /// drive the past-the-cap path without waiting out the production budget.
    #[cfg(test)]
    pub(crate) fn with_settle_timeout(mut self, settle_timeout: Duration) -> Self {
        self.settle_timeout = settle_timeout;
        self
    }

    /// Read the secret for `account`. `Ok(None)` when confirmed absent;
    /// `Err` on timeout / backing-error. Concurrent callers for the same `account`
    /// are coalesced into a single `spawn_blocking`; a cached result is served
    /// without touching the backing store until it expires.
    #[expect(
        clippy::missing_errors_doc,
        clippy::missing_panics_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn load(&self, account: &str) -> Result<Option<String>> {
        let action = {
            let mut state = self.state.lock().unwrap();
            match state.entries.get(account) {
                Some(Entry::Cached { value, expires_at }) if *expires_at > Instant::now() => {
                    return Ok(value.clone());
                }
                Some(Entry::InFlight { rx, started_at, .. }) => LoadAction::Wait {
                    rx: rx.clone(),
                    started_at: *started_at,
                },
                _ => {
                    let (tx, rx) = watch::channel::<Option<Result<Option<String>>>>(None);
                    let started_at = Instant::now();
                    let load_id = state.next_load_id;
                    state.next_load_id = state.next_load_id.wrapping_add(1);
                    state.entries.insert(
                        account.to_string(),
                        Entry::InFlight {
                            rx: rx.clone(),
                            started_at,
                            load_id,
                        },
                    );
                    LoadAction::Start { tx, rx, load_id }
                }
            }
        };
        match action {
            LoadAction::Wait { mut rx, started_at } => {
                let remaining = self.load_timeout.saturating_sub(started_at.elapsed());
                self.await_load(account, &mut rx, remaining).await
            }
            LoadAction::Start {
                tx,
                mut rx,
                load_id,
            } => {
                self.spawn_load(account.to_string(), tx, load_id);
                self.await_load(account, &mut rx, self.load_timeout).await
            }
        }
    }

    /// Read `account` from the backing store, bypassing a cached slot. The
    /// TTL cache only sees writes that go through this wrapper; the GitLab
    /// device flow writes its `FileSecretStore` handle directly, so a write
    /// path that decides whether to persist or delete on cached presence can
    /// act on a stale answer. A load already in flight is joined as usual —
    /// it is a live read of the backing store.
    pub(crate) async fn load_fresh(&self, account: &str) -> Result<Option<String>> {
        {
            let mut state = self.state.lock().unwrap();
            if matches!(state.entries.get(account), Some(Entry::Cached { .. })) {
                state.entries.remove(account);
            }
        }
        self.load(account).await
    }

    /// A private receipt namespace for one admitted settings operation. The
    /// backend/cache and completion owners remain shared across all clones.
    pub(crate) fn operation(&self) -> Self {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let owner = state.next_owner;
        state.next_owner += 1;
        Self {
            mutation_owner: Some(owner),
            ..self.clone()
        }
    }

    /// Direct credential/config owners retain their continuation after the
    /// caller's write budget expires. Only the response is allowed to time out.
    pub(crate) fn settled_operation(&self, expired: Arc<tokio::sync::Notify>) -> Self {
        Self {
            mutation_timeout: Some(expired),
            ..self.operation()
        }
    }

    #[cfg(test)]
    pub(crate) fn mutation_counts_for_test(&self) -> (usize, u64) {
        let state = self.state.lock().unwrap();
        (state.mutations.len(), state.next_owner)
    }

    /// Settle and acknowledge only this originating operation's receipts.
    /// Called with its account guards held, after response/compensation handling.
    pub(crate) async fn finish_operation(&self) {
        let records: Vec<_> = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mutations
            .iter()
            .filter(|record| record.owner == self.mutation_owner)
            .cloned()
            .collect();
        for record in records {
            if let Err(error) = self.finish_mutation(&record).await {
                tracing::warn!(account = %record.account, %error, "settings mutation settled with failure");
            }
            self.acknowledge(&record);
        }
    }

    pub(crate) async fn shutdown_mutations(&self) {
        self.mutation_tasks.drain_finite().await;
    }

    pub(crate) async fn shutdown_mutations_with_budget(
        &self,
        budget: std::time::Duration,
    ) -> usize {
        self.mutation_tasks.drain_finite_with_budget(budget).await
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn mutations_closed(&self) -> bool {
        self.mutation_tasks.is_closed()
    }

    fn acknowledge(&self, record: &SecretMutation) {
        // Only the originating operation may retire a finalized receipt.
        debug_assert_eq!(record.owner, self.mutation_owner);
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mutations
            .retain(|entry| entry.id != record.id);
    }

    /// Polling observers borrow the handle. Ready -> Captured is synchronous
    /// under the record lock, before finalization can fail or suspend. A later
    /// observer never polls a `JoinHandle` whose output has already been taken.
    async fn finish_mutation(&self, record: &SecretMutation) -> std::result::Result<(), String> {
        let mut state = record.state.lock().await;
        if let MutationState::Unstarted(write) = &mut *state {
            let write = write
                .take()
                .ok_or_else(|| "secret mutation lost its operation".to_string())?;
            *state = MutationState::Pending(tokio::task::spawn_blocking(write));
        }
        if let MutationState::Pending(handle) = &mut *state {
            #[cfg(not(test))]
            let joined = handle.await;
            #[cfg(test)]
            let joined = std::future::poll_fn(|cx| {
                use std::future::Future;
                let polled = std::pin::Pin::new(&mut *handle).poll(cx);
                if polled.is_pending() {
                    let notify = self.pending_polled.lock().unwrap().take();
                    if let Some(notify) = notify {
                        let _ = notify.send(());
                    }
                }
                polled
            })
            .await;
            let result = match joined {
                Ok(result) => result,
                Err(error) => Err(Error::Internal(format!(
                    "secret-store mutation task panicked: {error}"
                ))),
            };
            *state = MutationState::Captured(result);
            #[cfg(test)]
            {
                let fail = record.after_capture.lock().unwrap().take();
                if let Some(fail) = fail {
                    fail();
                }
            }
        }
        if let MutationState::Captured(result) = &*state {
            let outcome = result.as_ref().copied().map_err(ToString::to_string);
            // Invalidate cached and in-flight values before exposing settlement.
            let mut cache = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cache.entries.remove(&record.account);
            // A forge token's mutation may write its siblings too (a device
            // grant, or a guarded restore of the group).
            for sibling in forge_token_secret_siblings(&record.account) {
                cache.entries.remove(*sibling);
            }
            drop(cache);
            let MutationState::Captured(result) =
                std::mem::replace(&mut *state, MutationState::Captured(Ok(())))
            else {
                unreachable!()
            };
            *state = MutationState::Finalized {
                result: Some(result),
                outcome,
            };
            record
                .finalized
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        match &*state {
            MutationState::Finalized { outcome, .. } => outcome.clone(),
            _ => Err("secret mutation completion unavailable".into()),
        }
    }

    /// Only the originating writer consumes the original typed result. Other
    /// observers use the retained diagnostic outcome without taking its receipt.
    async fn mutation_result(&self, record: &SecretMutation) -> Result<()> {
        let _ = self.finish_mutation(record).await;
        let mut state = record.state.lock().await;
        match &mut *state {
            MutationState::Finalized { result, .. } => result
                .take()
                .ok_or_else(|| Error::Internal("secret mutation result already consumed".into()))?,
            _ => Err(Error::Internal("secret mutation result unavailable".into())),
        }
    }

    async fn mutate(
        &self,
        account: &str,
        write: impl FnOnce() -> Result<()> + Send + 'static,
    ) -> Result<()> {
        self.mutate_tracked(account, write).await.0
    }

    /// Execute a backing mutation and return `(result, timeout_generation)`
    /// where `timeout_generation` is `Some(gen)` iff this call hit
    /// `write_timeout` and quarantined a forge credential group.
    async fn mutate_tracked(
        &self,
        account: &str,
        write: impl FnOnce() -> Result<()> + Send + 'static,
    ) -> (Result<()>, Option<u64>) {
        let record = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let id = state.next_mutation;
            state.next_mutation += 1;
            let record = Arc::new(SecretMutation {
                id,
                owner: self.mutation_owner,
                account: account.into(),
                state: tokio::sync::Mutex::new(MutationState::Unstarted(Some(Box::new(write)))),
                timed_out: std::sync::atomic::AtomicBool::new(false),
                finalized: std::sync::atomic::AtomicBool::new(false),
                settling: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(test)]
                after_capture: Mutex::new(None),
            });
            #[cfg(test)]
            {
                let pause = self.before_mutation_admission.lock().unwrap().take();
                if let Some(pause) = pause {
                    pause();
                }
            }
            let this = self.clone();
            let completion = record.clone();
            // AsyncState -> tracker admission is synchronous. The tracker never
            // polls this future under its lock, and its drainer releases that
            // lock before joining. Do not await a record/task while holding
            // AsyncState: completion uses record -> AsyncState to invalidate.
            if self.mutation_tasks.spawn_draining(async move {
                #[cfg(test)]
                {
                    let held = this.completion_start.lock().unwrap().take();
                    if let Some(held) = held {
                        let _ = held.await;
                    }
                }
                if let Err(error) = this.finish_mutation(&completion).await {
                    tracing::warn!(account = %completion.account, %error, "secret-store mutation failed");
                }
            }).is_none() {
                // The private record was never observable. In particular, do
                // not acknowledge here: that would re-lock AsyncState.
                return (Err(Error::Internal("daemon is shutting down".into())), None);
            }
            state.mutations.push(record.clone());
            record
        };
        #[cfg(test)]
        {
            let fail = self.panic_mutation_caller.lock().unwrap().take();
            if let Some(fail) = fail {
                let _ = fail.await;
                panic!("injected operation-worker failure with outstanding mutation");
            }
        }
        if let Ok(result) = timeout(self.write_timeout, self.mutation_result(&record)).await {
            self.acknowledge(&record);
            (result, None)
        } else {
            record
                .timed_out
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let timeout_gen = ForgeCredentialGroup::for_account(account).map(|group| {
                self.quarantine_forge_credential(
                    group,
                    format!(
                        "secret-store write timed out for {account}; stored credential state is unknown"
                    ),
                )
            });
            self.warn_timeout(account, "secret-store write timed out");
            if let Some(expired) = &self.mutation_timeout {
                expired.notify_one();
                let result = self.mutation_result(&record).await;
                self.acknowledge(&record);
                return (result, timeout_gen);
            }
            (
                Err(Error::Internal(format!(
                    "secret-store write timed out for {account}"
                ))),
                timeout_gen,
            )
        }
    }

    /// Execute an atomic/whole-group forge persistence or revocation closure,
    /// settling any detached mutations on that group first and clearing
    /// quarantine only if the group write completes cleanly at the exact
    /// expected generation. Synchronous errors quarantine only once
    /// `write_started` flips true (after pre-write ownership/fence checks pass),
    /// so a stale rejected writer never quarantines a winning credential.
    async fn mutate_forge_group(
        &self,
        group: ForgeCredentialGroup,
        account: &str,
        write_started: Arc<std::sync::atomic::AtomicBool>,
        write: impl FnOnce() -> Result<()> + Send + 'static,
    ) -> Result<()> {
        self.settle_forge_group(group).await?;
        let gen_before = self.forge_quarantine_generation(group);
        let (result, timeout_gen) = self.mutate_tracked(account, write).await;
        match result {
            Ok(()) => {
                let expected_gen = timeout_gen.unwrap_or(gen_before);
                self.clear_forge_quarantine_if_generation(group, expected_gen);
                Ok(())
            }
            Err(err) => {
                if timeout_gen.is_none() && write_started.load(std::sync::atomic::Ordering::SeqCst)
                {
                    self.quarantine_forge_credential(
                        group,
                        format!("forge credential mutation failed for {account}: {err}"),
                    );
                }
                Err(err)
            }
        }
    }

    /// Caller waits remain bounded; the independently owned record retains
    /// the actual blocking result after timeout or cancellation.
    pub(crate) async fn store(&self, account: &str, value: &str) -> Result<()> {
        let inner = self.inner.clone();
        let owned_account = account.to_string();
        let owned_value = value.to_string();
        let operation = self.clone();
        self.mutate(account, move || {
            let _lease = operation
                .repository_write
                .as_ref()
                .map(|write| write.lease());
            operation.check_repository_write(&owned_account)?;
            inner.store(&owned_account, &owned_value)
        })
        .await?;
        self.set_cached(account, Some(value.into()));
        Ok(())
    }

    /// Keep the engine's opaque token write in the same completion records as
    /// provenance and orphan cleanup. Registration precedes the first effect;
    /// cache invalidation and the actual typed result survive worker failure.
    pub(crate) async fn persist_github_grant(
        &self,
        grant: intent_sourcecontrol::device_flow::GithubGrant,
        lease: Option<intent_sourcecontrol::device_flow::IdentityLease>,
    ) -> Result<()> {
        let write = grant.into_persistence(lease);
        let write_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mark_started = write_started.clone();
        #[cfg(test)]
        let before = self.before_github_persistence.lock().unwrap().take();
        let write = move || {
            #[cfg(test)]
            if let Some(before) = before {
                before()?;
            }
            mark_started.store(true, std::sync::atomic::Ordering::SeqCst);
            write()
        };
        self.mutate_forge_group(
            ForgeCredentialGroup::Github,
            crate::github_auth_ops::SECRET_ACCOUNT,
            write_started,
            write,
        )
        .await
    }

    /// The primary GitLab poll retains the opaque pair write and its actual
    /// result through the same completion records as settings mutations.
    pub(crate) async fn persist_gitlab_grant(
        &self,
        grant: intent_sourcecontrol::gitlab_auth::GitlabGrant,
        lease: intent_sourcecontrol::gitlab_auth::PersistenceLease,
    ) -> Result<()> {
        self.mutate_gitlab(grant.into_persistence(Some(lease)))
            .await
    }

    pub(crate) async fn persist_gitlab_pat(
        &self,
        store: intent_core::FileSecretStore,
        token: intent_sourcecontrol::SecretString,
        lease: intent_sourcecontrol::gitlab_auth::PersistenceLease,
    ) -> Result<()> {
        self.mutate_gitlab(intent_sourcecontrol::gitlab_auth::pat_persistence(
            store, token, lease,
        ))
        .await
    }

    pub(crate) async fn revoke_gitlab_token(
        &self,
        store: intent_core::FileSecretStore,
        lease: intent_sourcecontrol::gitlab_auth::PersistenceLease,
    ) -> Result<()> {
        self.mutate_gitlab(intent_sourcecontrol::gitlab_auth::token_revocation(
            store,
            Some(lease),
        ))
        .await
    }

    pub(crate) async fn persist_gitlab_grant_observed(
        &self,
        grant: intent_sourcecontrol::gitlab_auth::GitlabGrant,
        lease: intent_sourcecontrol::gitlab_auth::PersistenceLease,
        observer: Option<Arc<dyn intent_sourcecontrol::gitlab_auth::GitlabWriteObserver>>,
    ) -> Result<()> {
        if let Some(observer) = observer {
            let (write_started, observer) = QuarantineTrackingObserver::wrap(observer);
            self.mutate_gitlab_with_started(
                write_started,
                false,
                grant.into_persistence_observed(lease, observer),
            )
            .await
        } else {
            self.persist_gitlab_grant(grant, lease).await
        }
    }

    pub(crate) async fn persist_gitlab_pat_observed(
        &self,
        store: intent_core::FileSecretStore,
        token: intent_sourcecontrol::SecretString,
        lease: intent_sourcecontrol::gitlab_auth::PersistenceLease,
        observer: Option<Arc<dyn intent_sourcecontrol::gitlab_auth::GitlabWriteObserver>>,
    ) -> Result<()> {
        if let Some(observer) = observer {
            let (write_started, observer) = QuarantineTrackingObserver::wrap(observer);
            self.mutate_gitlab_with_started(
                write_started,
                false,
                intent_sourcecontrol::gitlab_auth::pat_persistence_observed(
                    store, token, lease, observer,
                ),
            )
            .await
        } else {
            self.persist_gitlab_pat(store, token, lease).await
        }
    }

    pub(crate) async fn revoke_gitlab_token_observed(
        &self,
        store: intent_core::FileSecretStore,
        lease: intent_sourcecontrol::gitlab_auth::PersistenceLease,
        observer: Option<Arc<dyn intent_sourcecontrol::gitlab_auth::GitlabWriteObserver>>,
    ) -> Result<()> {
        if let Some(observer) = observer {
            let (write_started, observer) = QuarantineTrackingObserver::wrap(observer);
            self.mutate_gitlab_with_started(
                write_started,
                false,
                intent_sourcecontrol::gitlab_auth::token_revocation_observed(
                    store, lease, observer,
                ),
            )
            .await
        } else {
            self.revoke_gitlab_token(store, lease).await
        }
    }

    async fn mutate_gitlab(
        &self,
        write: impl FnOnce() -> Result<()> + Send + 'static,
    ) -> Result<()> {
        self.mutate_gitlab_with_started(
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            true,
            write,
        )
        .await
    }

    async fn mutate_gitlab_with_started(
        &self,
        write_started: Arc<std::sync::atomic::AtomicBool>,
        mark_on_entry: bool,
        write: impl FnOnce() -> Result<()> + Send + 'static,
    ) -> Result<()> {
        // A write made under a lease (the GitLab refresh) keeps guarding it
        // on the blocking writer (`intent_store::LeaseWriteGuards`).
        let guards = intent_store::LeaseWriteGuards::current();
        let mark_started = write_started.clone();
        #[cfg(test)]
        let before = self.before_gitlab_persistence.lock().unwrap().take();
        let write = move || {
            #[cfg(test)]
            if let Some(before) = before {
                before()?;
            }
            if mark_on_entry {
                mark_started.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            guards.sync_scope(write)
        };
        self.mutate_forge_group(
            ForgeCredentialGroup::Gitlab,
            intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT,
            write_started,
            write,
        )
        .await
    }

    pub(crate) async fn delete(&self, account: &str) -> Result<()> {
        self.delete_tracked(account).await.0
    }

    pub(crate) async fn delete_tracked(&self, account: &str) -> (Result<()>, Option<u64>) {
        let inner = self.inner.clone();
        let owned_account = account.to_string();
        let operation = self.clone();
        let (result, timeout_gen) = self
            .mutate_tracked(account, move || {
                let _lease = operation
                    .repository_write
                    .as_ref()
                    .map(|write| write.lease());
                operation.check_repository_write(&owned_account)?;
                inner.delete(&owned_account)
            })
            .await;
        if result.is_ok() {
            self.set_cached(account, None);
        }
        (result, timeout_gen)
    }

    /// Undo this operation's write of `guard` (see
    /// [`SecretStore::restore_if_unchanged`]): put back `restore` only while
    /// `guard` still holds `written`. `Ok(false)`: another writer changed
    /// `guard` since, nothing was written, and that newer write stands.
    /// Runs as one mutation on `guard`, so a later settle on it waits for
    /// this restore too.
    pub(crate) async fn restore_if_unchanged(
        &self,
        guard: &str,
        written: Vec<String>,
        restore: Vec<(String, Option<String>)>,
    ) -> Result<bool> {
        let inner = self.inner.clone();
        let operation = self.clone();
        let restored = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let outcome = restored.clone();
        let owned_guard = guard.to_string();
        let accounts: Vec<String> = std::iter::once(guard.to_string())
            .chain(restore.iter().map(|(account, _)| account.clone()))
            .collect();
        let result = self
            .mutate(guard, move || {
                let _lease = operation
                    .repository_write
                    .as_ref()
                    .map(|write| write.lease());
                for (account, _) in &restore {
                    operation.check_repository_write(account)?;
                }
                let restore: Vec<(&str, Option<&str>)> = restore
                    .iter()
                    .map(|(account, prior)| (account.as_str(), prior.as_deref()))
                    .collect();
                let written: Vec<&str> = written.iter().map(String::as_str).collect();
                let done = inner.restore_if_unchanged(&owned_guard, &written, &restore)?;
                outcome.store(done, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            })
            .await;
        // Whichever way it went, the cache may no longer match the store.
        {
            let mut state = self.state.lock().unwrap();
            for account in &accounts {
                state.entries.remove(account);
            }
        }
        result.map(|()| restored.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// Observation only: a serialization observer cannot acknowledge another
    /// operation's receipt. Even a completed timeout remains visible to its
    /// original rollback. The bool means a timed-out mutation was observed,
    /// not that its backend result was successful.
    pub(crate) async fn settle_detached(&self, account: &str) -> Result<bool> {
        let records: Vec<_> = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mutations
            .iter()
            .filter(|r| r.account == account)
            .cloned()
            .collect();
        let observed = records
            .iter()
            .any(|r| r.timed_out.load(std::sync::atomic::Ordering::SeqCst));
        let deadline = Instant::now() + self.settle_timeout;
        for record in records {
            record
                .settling
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _observer = SettlementObserver(&record.settling);
            match timeout(
                deadline.saturating_duration_since(Instant::now()),
                self.finish_mutation(&record),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(%account, %error, "timed-out secret-store mutation failed");
                }
                Err(_) => {
                    let message = format!(
                        "secret-store mutation on {account} still running after {:.0?}; the stored credential state is unknown — reconcile it (re-authenticate) before retrying",
                        self.settle_timeout
                    );
                    if let Some(group) = ForgeCredentialGroup::for_account(account) {
                        self.quarantine_forge_credential(group, message.clone());
                    }
                    return Err(Error::Internal(message));
                }
            }
        }
        Ok(observed)
    }

    /// Kick off the blocking load for `account`, publishing the result via `tx`
    /// and swapping the `InFlight` slot for a Cached one if successful (errors never
    /// cache, so the next call re-attempts). Runs to completion even after every
    /// awaiting caller has timed out — that's the point: only ONE blocking-pool
    /// thread per account. The `load_id` generation guard ensures a delayed
    /// completion does NOT overwrite a slot that an intervening `store` / `delete` /
    /// newer load already refreshed: the write only happens if the slot is still
    /// the `InFlight` tagged with `load_id`.
    fn spawn_load(
        &self,
        account: String,
        tx: watch::Sender<Option<Result<Option<String>>>>,
        load_id: u64,
    ) {
        let inner = self.inner.clone();
        let state = self.state.clone();
        let ttl = self.cache_ttl;
        intent_core::spawn_daemon(async move {
            let load_account = account.clone();
            let result: Result<Option<String>> =
                match tokio::task::spawn_blocking(move || inner.load(&load_account)).await {
                    Ok(r) => r,
                    Err(join_err) => Err(Error::Internal(format!(
                        "secret-store load task panicked: {join_err}"
                    ))),
                };
            {
                let mut guard = state.lock().unwrap();
                let still_ours = matches!(
                    guard.entries.get(&account),
                    Some(Entry::InFlight { load_id: id, .. }) if *id == load_id,
                );
                if still_ours {
                    // Only cache successful results; errors force retry next call.
                    if let Ok(value) = &result {
                        guard.entries.insert(
                            account.clone(),
                            Entry::Cached {
                                value: value.clone(),
                                expires_at: Instant::now() + ttl,
                            },
                        );
                    } else {
                        // Remove the InFlight entry so the next call creates a fresh one.
                        guard.entries.remove(&account);
                    }
                }
            }
            let _ = tx.send(Some(result));
        });
    }

    /// Wait up to `remaining` for the in-flight load to publish a result; on
    /// timeout return `Err` (the current caller gives up but the underlying
    /// blocking task keeps running and will populate the cache when it
    /// eventually completes).
    async fn await_load(
        &self,
        account: &str,
        rx: &mut watch::Receiver<Option<Result<Option<String>>>>,
        remaining: Duration,
    ) -> Result<Option<String>> {
        if let Some(v) = rx.borrow().as_ref() {
            return match v {
                Ok(opt) => Ok(opt.clone()),
                Err(e) => Err(Error::Internal(e.to_string())),
            };
        }
        if remaining.is_zero() {
            self.warn_timeout(account, "secret-store load timed out");
            return Err(Error::Internal(format!(
                "secret-store load timed out for {account}"
            )));
        }
        let start = Instant::now();
        loop {
            let left = remaining.saturating_sub(start.elapsed());
            if left.is_zero() {
                self.warn_timeout(account, "secret-store load timed out");
                return Err(Error::Internal(format!(
                    "secret-store load timed out for {account}"
                )));
            }
            match timeout(left, rx.changed()).await {
                Ok(Ok(())) => {
                    if let Some(v) = rx.borrow().as_ref() {
                        return match v {
                            Ok(opt) => Ok(opt.clone()),
                            Err(e) => Err(Error::Internal(e.to_string())),
                        };
                    }
                }
                Ok(Err(_)) => {
                    return Err(Error::Internal(
                        "secret-store load watch channel closed".to_string(),
                    ))
                }
                Err(_) => {
                    self.warn_timeout(account, "secret-store load timed out");
                    return Err(Error::Internal(format!(
                        "secret-store load timed out for {account}"
                    )));
                }
            }
        }
    }

    /// Replace the cache slot for `account` with a fresh Cached entry (used by
    /// writes to reflect the just-persisted state, so a follow-up load doesn't
    /// have to hit the backing store again).
    fn set_cached(&self, account: &str, value: Option<String>) {
        let mut guard = self.state.lock().unwrap();
        guard.entries.insert(
            account.to_string(),
            Entry::Cached {
                value,
                expires_at: Instant::now() + self.cache_ttl,
            },
        );
    }

    /// Emit a rate-limited WARN naming `account` when a secret-store call times
    /// out, so a wedged backing store surfaces in the daemon log without spamming.
    fn warn_timeout(&self, account: &str, msg: &str) {
        let should = {
            let mut guard = self.state.lock().unwrap();
            let now = Instant::now();
            match guard.last_warn.get(account) {
                Some(prev) if now.duration_since(*prev) < self.warn_interval => false,
                _ => {
                    guard.last_warn.insert(account.to_string(), now);
                    true
                }
            }
        };
        if should {
            tracing::warn!(account = %account, "{msg}");
        }
    }

    /// Whether a call on `account` has hit its timeout (the rate-limited
    /// warning was recorded) — lets tests sequence a release deterministically.
    #[cfg(test)]
    fn timed_out(&self, account: &str) -> bool {
        self.state.lock().unwrap().last_warn.contains_key(account)
    }

    /// Timed-out mutations on `account` not yet claimed by
    /// [`settle_detached`](Self::settle_detached).
    #[cfg(test)]
    fn detached_len(&self, account: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .mutations
            .iter()
            .filter(|record| {
                record.account == account
                    && record.timed_out.load(std::sync::atomic::Ordering::SeqCst)
                    && record.settling.load(std::sync::atomic::Ordering::SeqCst) == 0
            })
            .count()
    }
}

/// Internal choice returned by the entry-map probe in [`AsyncSecretStore::load`].
enum LoadAction {
    /// A load is already in flight; wait on the existing receiver.
    Wait {
        rx: watch::Receiver<Option<Result<Option<String>>>>,
        started_at: Instant,
    },
    /// No load in flight; the current caller registered a new `InFlight` slot
    /// (tagged with `load_id`) and now owns the `spawn_blocking` / notify
    /// responsibility.
    Start {
        tx: watch::Sender<Option<Result<Option<String>>>>,
        rx: watch::Receiver<Option<Result<Option<String>>>>,
        load_id: u64,
    },
}

/// The value-type vocabulary of a [`SettingDefinition`] (PROTOCOL §5.12).
#[derive(Debug, Clone, Copy)]
pub(crate) enum SettingType {
    Boolean,
    Number {
        min: Option<f64>,
        max: Option<f64>,
    },
    String,
    /// A single string or an array of strings (`server.bindAddress`,
    /// monorepo#3314). Advertised as `string` on the wire so the FE keeps
    /// rendering the common single-value form; the array shape is accepted
    /// on write and echoed as-is on read.
    StringOrStringArray,
    Enum(&'static [&'static str]),
    /// Structured JSON (objects or arrays), e.g. `string[]` / `mcp.servers`.
    Object,
}

impl SettingType {
    fn wire_name(&self) -> &'static str {
        match self {
            SettingType::Boolean => "boolean",
            SettingType::Number { .. } => "number",
            SettingType::String | SettingType::StringOrStringArray => "string",
            SettingType::Enum(_) => "enum",
            SettingType::Object => "object",
        }
    }
}

/// One BE-owned setting definition (the schema half of §5.12's
/// `SettingDefinitionWithValue`). Ported from `app-settings-schema.ts`
/// `AppSettingDefinition`; group B adds the intentd-only host/daemon settings.
#[derive(Debug, Clone)]
pub(crate) struct SettingDefinition {
    pub path: &'static str,
    pub label: &'static str,
    pub description: &'static str,
    pub category: &'static str,
    pub ty: SettingType,
    pub default_value: Option<Value>,
    pub sensitive: bool,
    /// `server.auth.token` is read-only via the API (regenerate, not set).
    pub read_only: bool,
    /// Approximate prompt-token cost of the feature this setting gates (e.g.
    /// "~620 tokens/session"), rendered dimmed next to the toggle in the FE.
    /// Measured per the token-impact methodology (chars/4 on the prompt +
    /// tool-surface text the toggle adds); omitted from the wire when `None`.
    pub token_impact: Option<&'static str>,
}

impl SettingDefinition {
    /// Serialize the bare `SettingDefinition` (no `value`) per §5.12, including
    /// `enumValues`/`min`/`max`/`defaultValue`/`sensitive` only when present.
    fn definition_json(&self) -> Value {
        let mut m = Map::new();
        m.insert("path".into(), json!(self.path));
        m.insert("label".into(), json!(self.label));
        m.insert("description".into(), json!(self.description));
        m.insert("category".into(), json!(self.category));
        m.insert("type".into(), json!(self.ty.wire_name()));
        match self.ty {
            SettingType::Enum(values) => {
                m.insert("enumValues".into(), json!(values));
            }
            SettingType::Number { min, max } => {
                if let Some(min) = min {
                    m.insert("min".into(), json!(min));
                }
                if let Some(max) = max {
                    m.insert("max".into(), json!(max));
                }
            }
            _ => {}
        }
        if let Some(default) = &self.default_value {
            m.insert("defaultValue".into(), default.clone());
        }
        if self.sensitive {
            m.insert("sensitive".into(), json!(true));
        }
        // Always present (unlike the presence-detected flags above): a client
        // reads its absence as an older daemon, not as "proposable".
        m.insert("proposable".into(), json!(self.proposable()));
        if let Some(impact) = self.token_impact {
            m.insert("tokenImpact".into(), json!(impact));
        }
        Value::Object(m)
    }

    /// Whether an Assistant chat settings-change card may change this setting
    /// (`proposable` on the wire, §5.12). Secrets, read-only keys and the
    /// security-relevant families in [`PROPOSAL_EXCLUDED_PREFIXES`] /
    /// [`PROPOSAL_EXCLUDED_PATHS`] are never proposable; clients refuse a card
    /// change to a daemon setting unless this flag is `true`.
    pub(crate) fn proposable(&self) -> bool {
        !self.sensitive
            && !self.read_only
            && !PROPOSAL_EXCLUDED_PATHS.contains(&self.path)
            && !PROPOSAL_EXCLUDED_PREFIXES
                .iter()
                .any(|prefix| self.path.starts_with(prefix))
    }

    /// Attach an approximate token-impact annotation (`tokenImpact` on the
    /// wire) to this definition.
    fn with_token_impact(mut self, impact: &'static str) -> Self {
        self.token_impact = Some(impact);
        self
    }

    /// Validate `value` against this definition (type / enum / min / max).
    /// Failures surface as [`Error::InvalidParams`] → `-32602` (§5.12).
    fn validate(&self, value: &Value) -> Result<()> {
        let invalid = |msg: String| Err(Error::InvalidParams(msg));
        match self.ty {
            SettingType::Boolean => {
                if !value.is_boolean() {
                    return invalid(format!("{}: expected a boolean", self.path));
                }
            }
            SettingType::String => {
                if !value.is_string() {
                    return invalid(format!("{}: expected a string", self.path));
                }
            }
            SettingType::StringOrStringArray => {
                let array_of_strings = value
                    .as_array()
                    .is_some_and(|items| items.iter().all(Value::is_string));
                if !value.is_string() && !array_of_strings {
                    return invalid(format!(
                        "{}: expected a string or an array of strings",
                        self.path
                    ));
                }
            }
            SettingType::Object => {
                if !(value.is_object() || value.is_array()) {
                    return invalid(format!("{}: expected an object or array", self.path));
                }
            }
            SettingType::Enum(values) => match value.as_str() {
                Some(s) if values.contains(&s) => {}
                // A nullable enum (no default) accepts `null` as "unset".
                None if value.is_null() && self.default_value.is_none() => {}
                _ => {
                    return invalid(format!(
                        "{}: must be one of [{}]",
                        self.path,
                        values.join(", ")
                    ))
                }
            },
            // A nullable number (no default) accepts `null` as "unset".
            SettingType::Number { .. } if value.is_null() && self.default_value.is_none() => {}
            SettingType::Number { min, max } => {
                let Some(n) = value.as_f64() else {
                    return invalid(format!("{}: expected a number", self.path));
                };
                if WHOLE_DAY_PATHS.contains(&self.path)
                    && (n.fract() != 0.0 || n > f64::from(u32::MAX))
                {
                    return invalid(format!("{}: expected a whole number of days", self.path));
                }
                if let Some(min) = min {
                    if n < min {
                        return invalid(format!("{}: must be >= {min}", self.path));
                    }
                }
                if let Some(max) = max {
                    if n > max {
                        return invalid(format!("{}: must be <= {max}", self.path));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Setting families an Assistant chat card must never change, even though
/// they are neither sensitive nor read-only: the listener, auth and tunnel
/// (`server.`), guest access (`sharing.`), forge endpoints, OAuth clients and
/// credential routing (`sourceControl.`), account companions of stored
/// secrets (`accounts.`), running agents for other daemons
/// (`remoteAgents.`), composer autocomplete (`autocomplete.`), which sends
/// conversation text to a third-party gateway only after the Settings consent
/// step, and the desktop app's Labs mirrors (`labs.`), which its own switches
/// write. Users change these in Settings.
const PROPOSAL_EXCLUDED_PREFIXES: &[&str] = &[
    "server.",
    "autocomplete.",
    "sharing.",
    "sourceControl.",
    "accounts.",
    "remoteAgents.",
    "push.",
    "labs.",
];

/// Individual settings an Assistant chat card must never change: the primary
/// identity key, the Git SSH key, executables the daemon runs (provider CLIs,
/// auggie, the terminal shell), data/workspace locations, the command
/// permission rules, the prompt rules injected into every agent's system
/// prompt, opaque client/daemon state blobs, the daemon's mode and the other
/// local-seat settings.
const PROPOSAL_EXCLUDED_PATHS: &[&str] = &[
    intent_core::settings_file::WHISPER_ON_ORCHESTRATOR_SETTING,
    "identity.provider",
    "userRules",
    "workspaceRules",
    "workspace.sshKeyPath",
    "providers.paths",
    "context.auggiePath",
    "workspace.defaultShell",
    "storage.dataDir",
    "workspaces.root",
    "workspace.worktreesLocation",
    "permissions.rules",
    "quickActions.providerSettings",
    "repos.known",
    "workspace.changeHistory",
    "workspaceInitializer.state",
    "hardwareConsole.state",
    "providerSwitch.state",
    "setupScriptBanner.state",
    "daemon.mode",
    "agents.permissionPolicy",
];

/// Look up a definition by dotted `path`, or `None` when unknown.
pub(crate) fn find_definition(path: &str) -> Option<SettingDefinition> {
    definitions().into_iter().find(|d| d.path == path)
}

/// The model-valued settings keys whose string value must be a BARE model id
/// (no `provider:model` compounds — the wire contract since the compound-id
/// rejection). Object-shaped siblings (`model.providerDefaults`,
/// `quickActions.typeOverrides`) enforce the same rule on their map values.
const BARE_MODEL_STRING_PATHS: &[&str] = &["model.default", "quickActions.defaultModel"];
const BARE_MODEL_MAP_PATHS: &[&str] = &["model.providerDefaults", "quickActions.typeOverrides"];

/// `settings.update` guard: reject a compound `provider:model` value written
/// to a model-valued key with `-32602`, instead of persisting a value the
/// resolvers would then silently discard (they only accept bare ids). Blank
/// values pass — they read as unset.
fn validate_bare_model_id(path: &str, value: &Value) -> Result<()> {
    let reject = |value: &str| {
        Err(Error::InvalidParams(format!(
            "{path}: model values must be bare model ids without ':' (got \"{value}\"); \
             set the provider via model.defaultProvider instead"
        )))
    };
    if BARE_MODEL_STRING_PATHS.contains(&path) {
        if let Some(s) = value.as_str() {
            if s.contains(':') {
                return reject(s);
            }
        }
    }
    if BARE_MODEL_MAP_PATHS.contains(&path) {
        if let Some(map) = value.as_object() {
            for v in map.values() {
                if let Some(s) = v.as_str() {
                    if s.contains(':') {
                        return reject(s);
                    }
                }
            }
        }
    }
    Ok(())
}

fn boolean(
    path: &'static str,
    label: &'static str,
    description: &'static str,
    category: &'static str,
    default: bool,
) -> SettingDefinition {
    SettingDefinition {
        path,
        label,
        description,
        category,
        ty: SettingType::Boolean,
        default_value: Some(json!(default)),
        sensitive: false,
        read_only: false,
        token_impact: None,
    }
}

fn string(
    path: &'static str,
    label: &'static str,
    description: &'static str,
    category: &'static str,
    default: Option<&str>,
) -> SettingDefinition {
    SettingDefinition {
        path,
        label,
        description,
        category,
        ty: SettingType::String,
        default_value: default.map(|s| json!(s)),
        sensitive: false,
        read_only: false,
        token_impact: None,
    }
}

/// `server.bindAddress` (monorepo#3314): a single IP string (back-compat) or
/// an array of IP strings — one listener per address, same port. Semantic
/// validation (IP syntax, duplicates, unspecified-only-alone) happens in the
/// typed registry schema ([`intent_core::settings_file::BindAddress`]).
fn bind_address_definition() -> SettingDefinition {
    SettingDefinition {
        path: "server.bindAddress",
        label: "Bind address",
        description: "Address(es) the TCP listener binds: a single IP or a list of IPs \
                      (one listener per address, same port); 0.0.0.0 exposes it on every \
                      interface, including untrusted networks",
        category: "server",
        ty: SettingType::StringOrStringArray,
        default_value: Some(json!("127.0.0.1")),
        sensitive: false,
        read_only: false,
        token_impact: None,
    }
}

fn secret(
    path: &'static str,
    label: &'static str,
    description: &'static str,
    category: &'static str,
) -> SettingDefinition {
    SettingDefinition {
        path,
        label,
        description,
        category,
        ty: SettingType::String,
        default_value: None,
        sensitive: true,
        read_only: false,
        token_impact: None,
    }
}

fn number(
    path: &'static str,
    label: &'static str,
    description: &'static str,
    category: &'static str,
    min: Option<f64>,
    max: Option<f64>,
    default: f64,
) -> SettingDefinition {
    SettingDefinition {
        path,
        label,
        description,
        category,
        ty: SettingType::Number { min, max },
        default_value: Some(json!(default)),
        sensitive: false,
        read_only: false,
        token_impact: None,
    }
}

/// Catalog max for `agents.memoryBudgetMb` when total RAM cannot be detected
/// ([`host_total_memory_bytes`] is `None`), and the ceiling on the detected
/// value. Matches the static bound
/// [`intent_core::settings_file::SettingsFile`] enforces when parsing
/// `config.toml`, which stays machine-independent on purpose: a config file
/// written on one seat must not fail to parse on another.
const MEMORY_BUDGET_MAX_MB_FALLBACK: f64 = 1_024_000.0;

/// Total physical RAM in bytes, or `None` where `sysinfo` reports it as `0`
/// (its "unknown" on unsupported platforms).
///
/// The **one** RAM reading behind the `agents.memoryBudgetMb` contract: boot
/// wiring feeds it to [`agent_memory_budget_bytes`] to install the auto budget,
/// and the catalog derives the advertised `max` and `defaultValue` from it. The
/// two must not detect RAM independently — an earlier catalog read used the
/// Linux/macOS-only `/proc/meminfo` / `hw.memsize` probe while boot used
/// `sysinfo`, so a 32 GiB Windows host installed 12,288 MB and advertised the
/// 4,096 MB floor as its default.
///
/// Detected **once** and cached: `definitions()` is rebuilt by every
/// `settings.list` / `settings.get`, and the Linux detection reads
/// `/proc/meminfo`, so computing it inline would put a synchronous file read on
/// a client-facing read path. Installed physical RAM cannot change under a live
/// process, so this is the degenerate case of the derived-field ladder — the
/// value is invalidated by nothing, and one read off the first call is enough.
#[must_use]
pub fn host_total_memory_bytes() -> Option<u64> {
    static DETECTED: OnceLock<Option<u64>> = OnceLock::new();
    *DETECTED.get_or_init(|| {
        let mut sys = sysinfo::System::new().ok()?;
        sys.refresh_memory();
        Some(sys.total_memory()).filter(|&bytes| bytes > 0)
    })
}

/// Catalog max for `agents.memoryBudgetMb`: total physical RAM in MB, so the
/// FE renders a slider over the range the setting can meaningfully take,
/// falling back to [`MEMORY_BUDGET_MAX_MB_FALLBACK`] where detection is
/// unavailable.
///
/// Budgeting more than the machine has is not a configuration this daemon can
/// honour — the admission gate would simply never fire — so the bound also
/// makes `settings.update` reject such a value (`-32602`) rather than storing
/// a knob that silently does nothing.
///
/// This is the one catalog bound that deliberately does **not** match the
/// `config.toml` parse bound, so a `config.toml` carrying a budget above this
/// machine's RAM (hand-edited, or copied from a larger seat) still loads and
/// is still reported by `settings.get` / `settings.list` — with a `value`
/// above the advertised `max`. The alternative, tightening the parse bound to
/// match, is worse: it would make a config file machine-dependent and fail
/// `Config::resolve` — i.e. refuse to boot — on the smaller seat. The
/// inconsistency is confined to configs the API itself will no longer create,
/// and any write through `settings.update` brings the value back into range;
/// a client should clamp its slider rather than assume `value <= max`.
///
/// The divergence is **one-directional**: this bound is never looser than the
/// parse bound. See [`memory_budget_max_mb_for`] for why that matters.
///
/// Reads the cached [`host_total_memory_bytes`] — the same reading boot
/// installs the auto budget from.
fn memory_budget_max_mb() -> f64 {
    memory_budget_max_mb_for(host_total_memory_bytes())
}

/// [`memory_budget_max_mb`] against an explicit detection result, so every
/// branch is testable on a host where detection itself always succeeds and
/// reports one particular size.
///
/// A zero reading counts as "undetected": a max of 0 would collapse the slider
/// onto its own minimum and lock the setting off.
///
/// Detected RAM is **clamped** to [`MEMORY_BUDGET_MAX_MB_FALLBACK`], which is
/// also the `config.toml` parse bound. Without the clamp, a host with more
/// than 1,024,000 MB of RAM (a 1 TiB seat reports 1,048,576) would advertise a
/// max that `settings.update` accepts here and `SettingsFile::validate` then
/// rejects inside `SettingsRegistry::apply` — the catalog would be telling
/// clients a value is settable that the write path refuses. Clamping keeps the
/// asymmetry strictly one-directional (catalog bound ≤ parse bound), which is
/// the invariant every claim in these doc comments depends on.
/// A catalog byte bound as a number; the bounds are far below 2^53, so the
/// conversion is exact.
#[expect(clippy::cast_precision_loss)]
fn bytes_bound(bytes: u64) -> f64 {
    bytes as f64
}

// MiB counts above 2^53 do not occur; loss-free in f64.
#[expect(clippy::cast_precision_loss)]
fn memory_budget_max_mb_for(total_memory_bytes: Option<u64>) -> f64 {
    match total_memory_bytes.filter(|&bytes| bytes > 0) {
        // INVARIANT: this bound may be tighter than the `config.toml` parse
        // bound, never looser. Dropping the `.min` advertises a max the write
        // path rejects; see the doc comment above before changing it.
        Some(bytes) => ((bytes / (1024 * 1024)) as f64).min(MEMORY_BUDGET_MAX_MB_FALLBACK),
        None => MEMORY_BUDGET_MAX_MB_FALLBACK,
    }
}

/// Catalog default for `agents.memoryBudgetMb`: the budget the *absent* key
/// (auto) resolves to on this host, in MB — the same figure boot wiring
/// installs through [`agent_memory_budget_bytes`] via
/// [`crate::agent_manager::recommended_memory_budget_bytes`].
///
/// The wire `value` stays `null` while the key is absent (the registry reads
/// the file, not the catalog), so `defaultValue` is what lets a client tell
/// "auto, currently N MB" apart from an explicit `0` (off). Without it the FE
/// rendered the absent key as "Off" while the daemon was enforcing a budget.
/// Should the auto policy ever resolve to off, this must follow and advertise
/// `0` — the default describes what auto *does*, not a suggested value.
///
/// Reads the cached [`host_total_memory_bytes`] — the same reading boot
/// installs the auto budget from — so the two agree on every platform
/// `sysinfo` supports, not only where the older Linux/macOS probe did.
fn memory_budget_default_mb() -> f64 {
    memory_budget_default_mb_for(host_total_memory_bytes())
}

/// [`memory_budget_default_mb`] against an explicit detection result, so the
/// detected and undetected branches are both testable on one host.
///
/// An undetected total is treated as `0`, which the recommendation floors to
/// its 4 GB minimum — matching what boot installs when `sysinfo` reports no
/// RAM, so the advertised default never describes a budget the daemon does
/// not actually run.
///
/// The result is **clamped** to [`memory_budget_max_mb_for`] the same total:
/// `defaultValue` must satisfy the numeric schema it ships in. Above roughly
/// 2 TiB the recommendation `(RAM − 8 GiB) / 2` outgrows the 1,024,000 MB
/// parse bound the max is capped at; unclamped, it would advertise a default
/// the catalog itself rejects and no client can write back. There the daemon
/// still runs the unclamped recommendation — the clamp keeps the wire
/// description settable, it does not change the policy.
// MiB counts above 2^53 do not occur; loss-free in f64.
#[expect(clippy::cast_precision_loss)]
fn memory_budget_default_mb_for(total_memory_bytes: Option<u64>) -> f64 {
    let bytes =
        crate::agent_manager::recommended_memory_budget_bytes(total_memory_bytes.unwrap_or(0));
    ((bytes / (1024 * 1024)) as f64).min(memory_budget_max_mb_for(total_memory_bytes))
}

fn enumerated(
    path: &'static str,
    label: &'static str,
    description: &'static str,
    category: &'static str,
    values: &'static [&'static str],
    default: &'static str,
) -> SettingDefinition {
    SettingDefinition {
        path,
        label,
        description,
        category,
        ty: SettingType::Enum(values),
        default_value: Some(json!(default)),
        sensitive: false,
        read_only: false,
        token_impact: None,
    }
}

/// An [`enumerated`] setting without a default: unset (`null`) is a legal,
/// distinct state, and a `null` write clears it.
fn nullable_enumerated(
    path: &'static str,
    label: &'static str,
    description: &'static str,
    category: &'static str,
    values: &'static [&'static str],
) -> SettingDefinition {
    SettingDefinition {
        path,
        label,
        description,
        category,
        ty: SettingType::Enum(values),
        default_value: None,
        sensitive: false,
        read_only: false,
        token_impact: None,
    }
}

fn object(
    path: &'static str,
    label: &'static str,
    description: &'static str,
    category: &'static str,
    default: Option<Value>,
) -> SettingDefinition {
    SettingDefinition {
        path,
        label,
        description,
        category,
        ty: SettingType::Object,
        default_value: default,
        sensitive: false,
        read_only: false,
        token_impact: None,
    }
}

/// The full BE-owned setting schema (§9.8 groups A + B). Group C (FE-only) is
/// deliberately excluded — the daemon neither stores nor exposes it.
pub(crate) fn definitions() -> Vec<SettingDefinition> {
    let mut server_auth_token = secret(
        "server.auth.token",
        "WS auth token",
        "Bearer token for the TCP/WSS listener (regenerate-only)",
        "server",
    );
    server_auth_token.read_only = true;
    let mut specialists_dir = string(
        "specialists.dir",
        "Specialists directory",
        "Base specialist directory replacing the built-in set (INTENTD_SPECIALISTS_DIR startup pin or config.toml; read-only on the wire)",
        "providers",
        None,
    );
    specialists_dir.read_only = true;
    // Deprecated: kept in the catalog so `settings.get`/`settings.list` stay
    // answerable during the deprecation window, but read-only so no write path
    // can recreate the key after [`migrate_active_provider_setting`] removed
    // it from config.toml (`settings.update` tolerates-and-ignores it before
    // the read-only rejection would fire, so old clients never fail a batch).
    let mut providers_active = string(
        "providers.active",
        "Active provider (deprecated)",
        "Deprecated: superseded by model.defaultProvider (carried over and removed from \
         config.toml once at startup; never consulted; read-only on the wire)",
        "providers",
        None,
    );
    providers_active.read_only = true;
    // Deprecated like `providers.active`: superseded by the per-action keys
    // and folded into them once at boot.
    let mut quick_action_shared_model = string(
        "quickActions.defaultModel",
        "Shared quick action model (deprecated)",
        "Deprecated: superseded by quickActions.typeOverrides (copied into each action and \
         removed from config.toml once at startup; never consulted; read-only on the wire)",
        "providers",
        None,
    );
    quick_action_shared_model.read_only = true;
    let mut quick_action_shared_effort = string(
        "quickActions.defaultReasoningEffort",
        "Shared quick action effort (deprecated)",
        "Deprecated: superseded by quickActions.typeReasoningEffortOverrides (copied into each \
         action and removed from config.toml once at startup; never consulted; read-only on \
         the wire)",
        "providers",
        None,
    );
    quick_action_shared_effort.read_only = true;
    vec![
        // --- Group A: providers / agents -----------------------------------
        providers_active,
        object(
            "providers.enabled",
            "Enabled providers",
            "Providers offered to users",
            "providers",
            None,
        ),
        object(
            "providers.order",
            "Provider order",
            "Display order for enabled providers in settings and model pickers",
            "providers",
            Some(json!([])),
        ),
        object(
            "providers.fastMode",
            "Fast mode",
            "Per-provider Fast mode preference, applied before the next turn when supported by the selected model and account",
            "providers",
            Some(json!({})),
        ),
        object(
            "providers.paths",
            "Provider paths",
            "Per-provider CLI path overrides",
            "providers",
            Some(json!({})),
        ),
        string(
            "model.default",
            "Default model",
            "Fallback model for new agents (a bare model id; pair with model.defaultProvider)",
            "providers",
            None,
        ),
        string(
            "model.defaultProvider",
            "Default provider",
            "Provider new agents run on when none is requested explicitly (blank means unset)",
            "providers",
            None,
        ),
        object(
            "model.providerDefaults",
            "Provider default models",
            "Default model per provider",
            "providers",
            Some(json!({})),
        ),
        string(
            "model.defaultReasoningEffort",
            "Default reasoning effort",
            "Fallback reasoning effort for new agents (provider-defined value, stored as-is; blank means unset)",
            "providers",
            None,
        ),
        quick_action_shared_model,
        object(
            "quickActions.typeOverrides",
            "Quick action model overrides",
            "Model per quick action (commit, pr, review, walkthrough); blank or absent uses the provider default",
            "providers",
            Some(json!({})),
        ),
        quick_action_shared_effort,
        object(
            "quickActions.typeReasoningEffortOverrides",
            "Quick action effort overrides",
            "Per-action reasoning effort; blank or absent uses the provider default",
            "providers",
            Some(json!({})),
        ),
        object(
            "quickActions.providerSettings",
            "Per-provider quick action settings",
            "Per-provider quick-action settings",
            "providers",
            Some(json!({})),
        ),
        string(
            "specialists.default",
            "Default specialist",
            "Specialist applied when none is chosen",
            "providers",
            None,
        ),
        specialists_dir,
        // --- Group A: workspace / git ---------------------------------------
        string(
            "workspace.branchPrefix",
            "Branch prefix",
            "Prefix for agent-created branches",
            "workspace",
            None,
        ),
        string(
            "workspace.worktreesLocation",
            "Worktrees location",
            "Directory for created worktrees",
            "workspace",
            None,
        ),
        string(
            "workspace.sshKeyPath",
            "SSH key path",
            "Path to the SSH key used for git",
            "workspace",
            None,
        ),
        string(
            "workspace.defaultShell",
            "Default shell",
            "Shell used for terminals/scripts",
            "workspace",
            None,
        ),
        boolean(
            "git.autoCommit",
            "Auto-commit",
            "Allow agents to commit without explicit user request",
            "git",
            true,
        ),
        // Whole days; 0 (the default) turns the idle auto-archive sweep off.
        number(
            AUTO_ARCHIVE_IDLE_AFTER_DAYS_PATH,
            "Auto-archive idle workspaces (days)",
            "Archive workspaces with no activity for this many days; archiving stops their agents, hooks and monitors and keeps their folders, and workspaces with uncommitted changes or unpushed commits are skipped (0 = off, the default)",
            "workspace",
            Some(0.0),
            None,
            f64::from(intent_core::settings_file::DEFAULT_AUTO_ARCHIVE_IDLE_AFTER_DAYS),
        ),
        // Optional positive integer; the absent key (no default) is off.
        SettingDefinition {
            path: PURGE_ARCHIVED_AFTER_DAYS_PATH,
            label: "Purge archived workspace folders (days)",
            description: "Delete the folders of workspaces archived longer than this many days to free disk space; conversations, notes, tasks and the git branch are kept, and folders with uncommitted changes are skipped (absent = off)",
            category: "workspace",
            ty: SettingType::Number {
                min: Some(1.0),
                max: None,
            },
            default_value: None,
            sensitive: false,
            read_only: false,
            token_impact: None,
        },
        // Whole hours; 0 turns the daily re-clone of warmed repo caches off.
        number(
            REPO_CACHE_REFRESH_HOURS_PATH,
            "Repository cache refresh (hours)",
            "How often Intent makes a fresh clone of a cached repository whose .intent/config.json sets cacheWarmScript and runs that script in it, so new workspaces start with its downloads and build output (0 = off; max 720; read live)",
            "workspace",
            Some(0.0),
            Some(f64::from(
                intent_core::settings_file::REPO_CACHE_REFRESH_HOURS_MAX,
            )),
            f64::from(intent_core::settings_file::DEFAULT_REPO_CACHE_REFRESH_HOURS),
        ),
        // --- Group A: MCP ----------------------------------------------------
        boolean(
            "mcp.enableUserServers",
            "Enable user MCP servers",
            "Start user-scoped MCP servers",
            "mcp",
            true,
        ),
        object(
            "mcp.disabledServers",
            "Disabled MCP servers",
            "Server ids that stay stopped",
            "mcp",
            Some(json!([])),
        ),
        secret(
            "mcp.servers",
            "MCP servers",
            "External MCP server configs (secrets in the secrets file)",
            "mcp",
        ),
        // --- Group A: user notifications --------------------------------------
        // Ports the FE `notificationSettings` electron-store bag (four fields
        // surfaced individually via the FE app-settings schema `notifications.*`
        // paths) so the daemon owns the persisted notification user prefs and
        // the legacy `settings` electron-store can retire (§9.8 group A).
        boolean(
            "notifications.enabled",
            "Notifications enabled",
            "Whether app notifications are enabled",
            "notifications",
            true,
        ),
        boolean(
            "notifications.soundEnabled",
            "Notification sounds",
            "Whether notification sounds are enabled",
            "notifications",
            true,
        ),
        boolean(
            "notifications.soundOnlyWhenUnfocused",
            "Sound only when unfocused",
            "Only play notification sounds when the app is unfocused",
            "notifications",
            true,
        ),
        number(
            "notifications.volume",
            "Notification volume",
            "Notification sound volume from 0 to 1",
            "notifications",
            Some(0.0),
            Some(1.0),
            0.5,
        ),
        boolean(
            "rtk.enabled",
            "RTK enabled",
            "Enable RTK compressed CLI output mode in agent prompts",
            "tools",
            false,
        ),
        boolean(
            "push.relayEnabled",
            "Push relay",
            "Publish workspace activity to the push relay for iOS Live Activities and alerts",
            "notifications",
            false,
        ),
        // --- Group B: server / transport ------------------------------------
        string(
            "server.socketPath",
            "Socket path",
            "Unix socket path for the UDS listener",
            "server",
            None,
        ),
        bind_address_definition(),
        number(
            "server.port",
            "Legacy port (unused)",
            "Preserved for compatibility; unused by listeners. Use server.wsApi.port for backend connections",
            "server",
            Some(1024.0),
            Some(65535.0),
            5181.0,
        ),
        number(
            "server.wsApi.port",
            "Backend connection port",
            "TCP port for backend connections over WSS (server.wsApi.port)",
            "server",
            Some(1024.0),
            Some(65535.0),
            5181.0,
        ),
        boolean(
            "server.wsApi.enabled",
            "WS API enabled",
            "Enable the TCP/WSS listener at runtime",
            "server",
            false,
        ),
        boolean(
            "server.tunnel.enabled",
            "Tunnel enabled",
            "Run the bundled tailcat sidecar forwarding tunnel traffic to the local WSS \
             port (requires the WSS listener to be enabled)",
            "server",
            false,
        ),
        string(
            "server.tunnel.derpUrl",
            "Tunnel DERP URL",
            "Optional self-hosted DERP relay URL for the tailcat tunnel; empty uses \
             tailcat's default relay",
            "server",
            None,
        ),
        boolean(
            "server.tunnel.only",
            "Tunnel only",
            "Accept tunnel-forwarded traffic only: the WSS listener binds loopback, \
             refusing direct LAN connections",
            "server",
            false,
        ),
        boolean(
            "server.tls.enabled",
            "TLS enabled",
            "Enable TLS for the TCP listener",
            "server",
            false,
        ),
        boolean(
            "server.auth.enabled",
            "Auth enabled",
            "Require a bearer token on TCP",
            "server",
            true,
        ),
        server_auth_token,
        object(
            "server.originAllowList",
            "Origin allow-list",
            "Permitted WS origins",
            "server",
            None,
        ),
        number(
            "server.maxOutstandingRpcs",
            "Max outstanding RPCs",
            "Daemon-wide cap on outstanding slow-path RPCs across every connection; over-limit requests are rejected with -32011 \"Server overloaded\" (0 = unlimited; changes apply on daemon restart)",
            "server",
            Some(0.0),
            Some(100_000.0),
            256.0,
        ),
        string(
            "sharing.machineName",
            "Shared machine name",
            "Name shown to collaborators; empty uses the OS machine name",
            "sharing",
            Some(""),
        ),
        number(
            "sharing.maxGuestsPerWorkspace",
            "Max guests per workspace",
            "Guests one workspace admits besides its owner: open invites count at mint time, collaborators at join time; over-limit invites are refused with guest-limit and over-limit joins with workspace-full (0 closes every workspace to guests)",
            "sharing",
            Some(0.0),
            Some(100.0),
            10.0,
        ),
        number(
            "sharing.maxGuestConnections",
            "Max guest connections",
            "Listener-wide cap on concurrent WSS connections held by guests; the owner's credential is never counted and over-limit upgrades are refused with 503 (0 = unlimited; applies live to new connections, never disconnects admitted guests)",
            "sharing",
            Some(0.0),
            Some(100_000.0),
            40.0,
        ),
        number(
            "sharing.maxConnectionsPerGuest",
            "Max connections per guest",
            "Concurrent WSS connections one guest may hold; over-limit upgrades are refused with 503 (0 = unlimited; applies live to new connections, never disconnects admitted guests)",
            "sharing",
            Some(0.0),
            Some(1_000.0),
            4.0,
        ),
        // --- Group B: source control ----------------------------------------
        enumerated(
            "sourceControl.activeProvider",
            "Source-control provider",
            "Active forge implementation",
            "sourceControl",
            &["github"],
            "github",
        ),
        enumerated(
            "sourceControl.github.tokenSource",
            "GitHub token source",
            "Where the GitHub token comes from: auto tries the secrets store, then \
             environment variables, then the gh CLI",
            "sourceControl",
            &["auto", "env", "gh-cli", "explicit"],
            "auto",
        ),
        secret(
            intent_sourcecontrol::token::SECRET_ACCOUNT,
            "GitHub token",
            "PAT used by the GitHub client",
            "sourceControl",
        ),
        string(
            "sourceControl.github.apiBaseUrl",
            "GitHub API base URL",
            "GitHub (Enterprise) API base",
            "sourceControl",
            Some("https://api.github.com"),
        ),
        string(
            "sourceControl.github.oauthClientId",
            "GitHub OAuth client ID",
            "OAuth App client id for the device flow (public, not a secret)",
            "sourceControl",
            Some(intent_core::settings_file::DEFAULT_GITHUB_OAUTH_CLIENT_ID),
        ),
        boolean(
            "sourceControl.github.exposeGitCredentialToChildren",
            "Expose Git credential to terminals and agents",
            "Inject the daemon-managed GitHub credential into child process \
             environments as a scoped github.com-only credential helper — \
             never as a raw GITHUB_TOKEN/GH_TOKEN",
            "sourceControl",
            true,
        ),
        string(
            "sourceControl.gitlab.instanceBaseUrl",
            "GitLab instance root",
            "Logical HTTPS instance root including port and installation path",
            "integrations",
            None,
        ),
        string(
            "sourceControl.gitlab.host",
            "GitLab host",
            "The bound GitLab instance as a bare host[:port] (no scheme); written by a \
             successful sourceControl.connect for gitlab",
            "sourceControl",
            Some(intent_core::settings_file::DEFAULT_GITLAB_HOST),
        ),
        boolean(
            "sourceControl.gitlab.shareTokenWithRemoteMachines",
            "Share the GitLab token with remote machines",
            "Hand the daemon's GitLab token to its remote machines, where every remote \
             agent gets it as GITLAB_TOKEN and agents of a GitLab workspace can push and \
             use glab",
            "sourceControl",
            true,
        ),
        secret(
            intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT,
            "GitLab token",
            "Access token used by the GitLab client (device grant or personal access token)",
            "sourceControl",
        ),
        string(
            "sourceControl.gitlab.oauthClientId",
            "GitLab OAuth client ID",
            "Public OAuth application id for the device authorization grant against the \
             host; empty means the built-in gitlab.com id (gitlab.com only)",
            "sourceControl",
            None,
        ),
        string(
            "sourceControl.gitlab.apiBaseUrl",
            "GitLab API base URL",
            "Optional origin override for API calls to the bound host (test seam); never \
             changes the reported host",
            "sourceControl",
            None,
        ),
        nullable_enumerated(
            "identity.provider",
            "Identity provider",
            "The linked forge the primary user's identity is keyed by; unset means the only \
             connected forge (github when both are). Changing it re-keys the primary identity",
            "sourceControl",
            &["github", "gitlab"],
        ),
        // --- Group A: Linear integration --------------------------------------
        secret(
            intent_linear::token::SECRET_ACCOUNT,
            "Linear API key",
            "API key used by the Linear integration",
            "linear",
        ),
        // --- Group A: Sentry account -----------------------------------------
        secret(
            crate::sentry_ops::TOKEN_SETTING_PATH,
            "Sentry API token",
            "API token used by the Sentry integration",
            "accounts",
        ),
        string(
            crate::sentry_ops::ORGANIZATION_SETTING_PATH,
            "Sentry organization",
            "Sentry organization slug (non-secret companion of accounts.sentry.token)",
            "accounts",
            None,
        ),
        // --- Group A: voice (speech-to-text) -----------------------------------
        enumerated(
            "voice.provider",
            "Voice provider",
            "Active speech-to-text provider for voice.transcribe (whisper runs locally, no API key)",
            "voice",
            &["elevenlabs", "openai", "fal", "whisper"],
            "elevenlabs",
        ),
        string(
            "voice.language",
            "Voice language",
            "Default transcription language hint (ISO-639-1 code) when a voice.transcribe call has no per-call language; unset means auto-detect",
            "voice",
            None,
        ),
        secret(
            intent_voice::token::ELEVENLABS_SECRET_ACCOUNT,
            "ElevenLabs API key",
            "API key used by the ElevenLabs Scribe transcription provider",
            "voice",
        ),
        secret(
            intent_voice::token::OPENAI_SECRET_ACCOUNT,
            "OpenAI API key",
            "API key used by the OpenAI transcription provider",
            "voice",
        ),
        enumerated(
            "voice.openai.model",
            "OpenAI voice model",
            "Transcription model used by the OpenAI provider",
            "voice",
            &["gpt-4o-transcribe", "gpt-4o-mini-transcribe", "whisper-1"],
            "gpt-4o-transcribe",
        ),
        secret(
            intent_voice::token::FAL_SECRET_ACCOUNT,
            "fal.ai API key",
            "API key used by fal.ai dictation",
            "voice",
        ),
        enumerated(
            "voice.fal.model",
            "fal.ai dictation model",
            "Transcription model used by fal.ai",
            "voice",
            intent_voice::providers::fal::MODELS,
            intent_voice::providers::fal::SCRIBE_V2,
        ),
        enumerated(
            crate::voice_ops::WHISPER_MODEL_SETTING_PATH,
            "Whisper model",
            "Local model used by the whisper provider; download it with voice.whisperModels.download",
            "voice",
            intent_voice::whisper::MODEL_IDS,
            intent_voice::whisper::DEFAULT_MODEL,
        ),
        boolean(
            intent_core::settings_file::WHISPER_ON_ORCHESTRATOR_SETTING,
            "Local Whisper on an orchestrator",
            "Let a daemon in orchestrator mode run the whisper provider and keep its models on its own host; other modes ignore it. Changeable only over the local socket; takes effect at once, and connected apps see it when they reconnect",
            "voice",
            true,
        ),
        number(
            "voice.workspaceVocabulary.maxTerms",
            "Workspace vocabulary max terms",
            "Cap on the auto-derived workspace vocabulary injected into voice.transcribe calls with a workspaceId and served by voice.getWorkspaceVocabulary (0 disables)",
            "voice",
            Some(0.0),
            Some(100.0),
            50.0,
        ),
        object(
            "voice.vocabulary",
            "Voice vocabulary",
            "Vocabulary terms (string array) biased into every voice.transcribe call",
            "voice",
            Some(json!(crate::voice_ops::DEFAULT_VOCABULARY)),
        ),
        // --- Group A: composer autocomplete (input.autocomplete) --------------
        boolean(
            "autocomplete.enabled",
            "Suggest as you type",
            "Ask the autocomplete service for a short continuation of the composer draft \
             (input.autocomplete); sends the draft and recent conversation text to the service",
            "autocomplete",
            false,
        ),
        enumerated(
            "autocomplete.service",
            "Autocomplete service",
            "OpenAI-compatible gateway asked for suggestions: Kilo Gateway (free models work \
             without a key) or OpenRouter (needs a key)",
            "autocomplete",
            &["kilo", "openrouter"],
            "kilo",
        ),
        enumerated(
            "autocomplete.model",
            "Autocomplete model",
            "Base model id used for suggestions; the daemon adds the :free suffix on Kilo \
             without a key",
            "autocomplete",
            &["nvidia/nemotron-3.5-lightning", "particle-ai/particle-1"],
            "nvidia/nemotron-3.5-lightning",
        ),
        secret(
            crate::autocomplete_ops::KILO_KEY_PATH,
            "Kilo API key",
            "Optional Kilo Gateway API key; with a key, suggestions use the paid model \
             without the hourly free limit",
            "autocomplete",
        ),
        secret(
            crate::autocomplete_ops::OPENROUTER_KEY_PATH,
            "OpenRouter API key",
            "OpenRouter API key; required when the autocomplete service is OpenRouter",
            "autocomplete",
        ),
        // --- Group A: persisted permission rules ------------------------------
        // Port of the FE `ConfigManager` `config.permissions.rules` bag: an array
        // of command allow/deny/ask entries with optional expiries. Structure is
        // opaque here; the runtime enforcement path validates entries.
        object(
            "permissions.rules",
            "Command permission rules",
            "Persisted command allow/deny/ask rules",
            "permissions",
            Some(json!([])),
        ),
        // --- Group A: user + workspace prompt-rules ---------------------------
        // Ports of `ConfigManager` `config.userRules` and `config.workspaceRules`:
        // free-form content injected into agent system prompts. Kept as opaque
        // objects here; the prompt-assembly pipeline validates internal shape.
        object(
            "userRules",
            "User rules",
            "Global user prompt-rule content injected into agent system prompts",
            "rules",
            Some(json!({})),
        ),
        object(
            "workspaceRules",
            "Workspace rules",
            "Workspace-scoped prompt-rule content injected into agent system prompts",
            "rules",
            Some(json!({})),
        ),
        // --- Group A: cross-workspace known repos -----------------------------
        // Port of the FE `repo-registry` electron-store: the ordered list of
        // recently used repositories the FE surfaces in "recent repos" UI.
        object(
            "repos.known",
            "Known repositories",
            "Recently used repositories tracked across workspaces",
            "repos",
            Some(json!([])),
        ),
        // --- Group A: persisted workspace change history ----------------------
        // Port of the FE default `config.json` `changeHistory` bag: per-workspace
        // durable diff summaries the FE renders in the change-history UI.
        object(
            "workspace.changeHistory",
            "Workspace change history",
            "Per-workspace persisted diff summaries",
            "workspace",
            Some(json!({})),
        ),
        // --- Group A: workspace initializer form state ------------------------
        // Persisted home-screen workspace-initializer form state: last selected
        // repository, recent repositories, branch-by-repo, form drafts.
        object(
            "workspaceInitializer.state",
            "Workspace initializer state",
            "Persisted home-screen workspace-initializer form state (last selected repo, recent repos, branch-by-repo, form drafts)",
            "workspace",
            Some(json!({})),
        ),
        // --- Group A: hardware console state ----------------------------------
        // Persisted FE-owned hardware-console (control surface) configuration:
        // key assignments, action mappings, prompt-picker limit.
        object(
            "hardwareConsole.state",
            "Hardware console state",
            "Persisted hardware-console configuration (key assignments, action mappings, prompt-picker limit)",
            "hardware",
            Some(json!({})),
        ),
        // --- Group A: provider switch state -----------------------------------
        // FE-owned memory of the last provider/model chosen per failed
        // (provider, model) pair in the bulk "Switch all" dialog.
        object(
            "providerSwitch.state",
            "Provider switch choices",
            "Last provider and model chosen per failed provider and model when switching failed agents in bulk",
            "providers",
            Some(json!({})),
        ),
        // --- Group A: setup script banner state -------------------------------
        // FE-owned per-repository/folder dismissal memory for the terminal
        // setup-script suggestion banner.
        object(
            "setupScriptBanner.state",
            "Setup script banner state",
            "Per-repository and per-folder dismissals for the terminal setup script suggestion banner",
            "workspace",
            Some(json!({})),
        ),
        // --- Group B: context engine ----------------------------------------
        boolean(
            "context.enabled",
            "Context engine",
            "Enable the auggie context engine",
            "context",
            true,
        ),
        string(
            "context.auggiePath",
            "auggie path",
            "Path to the auggie binary",
            "context",
            None,
        ),
        boolean(
            "context.allowIndexing",
            "Allow indexing",
            "Permit codebase indexing",
            "context",
            true,
        ),
        // --- Group B: storage / runtime -------------------------------------
        string(
            "storage.dataDir",
            "Data directory",
            "Daemon data directory",
            "storage",
            None,
        ),
        boolean(
            "storage.autoCleanupEnabled",
            "Proactive disk cleanup",
            "Automatically delete prioritized temporary artifacts when disk space is low or predicted to run out",
            "storage",
            intent_core::storage::DEFAULT_STORAGE_AUTO_CLEANUP_ENABLED,
        ),
        number(
            "storage.lowSpaceThresholdGb",
            "Low-space threshold (GiB)",
            "Trigger proactive cleanup when available disk space falls below this limit",
            "storage",
            Some(f64::from(intent_core::storage::STORAGE_LOW_SPACE_THRESHOLD_GB_MIN)),
            Some(f64::from(intent_core::storage::STORAGE_LOW_SPACE_THRESHOLD_GB_MAX)),
            f64::from(intent_core::storage::DEFAULT_STORAGE_LOW_SPACE_THRESHOLD_GB),
        ),
        number(
            "storage.targetFreeSpaceGb",
            "Target free space (GiB)",
            "Stop proactive cleanup once available disk space reaches this target",
            "storage",
            Some(f64::from(intent_core::storage::STORAGE_TARGET_FREE_SPACE_GB_MIN)),
            Some(f64::from(intent_core::storage::STORAGE_TARGET_FREE_SPACE_GB_MAX)),
            f64::from(intent_core::storage::DEFAULT_STORAGE_TARGET_FREE_SPACE_GB),
        ),
        number(
            "storage.predictHorizonHours",
            "Predictive horizon (hours)",
            "Trigger proactive cleanup when the current consumption rate predicts running out of disk within this window",
            "storage",
            Some(f64::from(intent_core::storage::STORAGE_PREDICT_HORIZON_HOURS_MIN)),
            Some(f64::from(intent_core::storage::STORAGE_PREDICT_HORIZON_HOURS_MAX)),
            f64::from(intent_core::storage::DEFAULT_STORAGE_PREDICT_HORIZON_HOURS),
        ),
        number(
            "storage.idleArtifactAgeHours",
            "Idle build artifact age (hours)",
            "Minimum idle time before untracked build artifacts in non-archived workspaces become eligible for cleanup",
            "storage",
            Some(f64::from(intent_core::storage::STORAGE_IDLE_ARTIFACT_AGE_HOURS_MIN)),
            Some(f64::from(intent_core::storage::STORAGE_IDLE_ARTIFACT_AGE_HOURS_MAX)),
            f64::from(intent_core::storage::DEFAULT_STORAGE_IDLE_ARTIFACT_AGE_HOURS),
        ),
        boolean(
            "storage.autoCleanupIncludeArchivedWorkspaces",
            "Auto-retire clean archived workspaces",
            "Allow proactive cleanup to also retire clean archived workspaces when caches and build artifacts are not enough",
            "storage",
            intent_core::storage::DEFAULT_STORAGE_AUTO_CLEANUP_INCLUDE_ARCHIVED,
        ),
        string(
            "workspaces.root",
            "Workspaces root",
            "Root directory for workspaces",
            "storage",
            None,
        ),
        enumerated(
            "logging.level",
            "Log level",
            "Daemon log verbosity",
            "logging",
            &["error", "warn", "info", "debug", "trace"],
            "info",
        ),
        number(
            "agents.maxConcurrent",
            "Max concurrent agents",
            "Concurrent agent session cap (0 = auto based on system RAM; changes apply on daemon restart)",
            "agents",
            Some(0.0),
            Some(200.0), // Upper bound to prevent resource exhaustion
            0.0,
        ),
        // The default is the *absent* key (auto, monorepo#2063); `default_value`
        // advertises the budget auto resolves to on this host so a client can
        // tell auto apart from an explicit 0 while `value` reads null.
        SettingDefinition {
            path: "agents.memoryBudgetMb",
            label: "Agent memory budget (MB)",
            description: "Aggregate resident memory of the daemon's whole child-process tree. The budget reclaims only when two conditions hold at once: the tree is over budget AND the host's available memory is below 8 GiB plus one provisional agent (~660 MB); then new agent spawns queue behind idle-process eviction and a background sweep drains idle agents largest-first. An over-budget tree on a host with more available memory than that is left alone, whatever the budget value. When available memory cannot be sampled the budget is strict: over budget alone reclaims (absent = auto, the RAM-derived budget advertised as this setting's default; 0 = off; nothing running is ever killed; changes apply on daemon restart)",
            category: "agents",
            ty: SettingType::Number {
                min: Some(0.0),
                max: Some(memory_budget_max_mb()),
            },
            default_value: Some(json!(memory_budget_default_mb())),
            sensitive: false,
            read_only: false,
            token_impact: None,
        },
        // Absent = auto (#9809); `default_value` advertises the ceiling auto
        // resolves to from this host's RAM, like `agents.memoryBudgetMb`.
        SettingDefinition {
            path: "agents.workloadMemoryMaxMb",
            label: "Workload memory ceiling (MB)",
            description: "Linux only: the memory limit of the shared cgroup that agents, scripts, terminals, host.exec commands, MCP servers and model servers run in, so a runaway workload is killed inside it while the daemon keeps running. Needs a writable cgroup v2 (root, or a systemd unit with Delegate=memory pids); otherwise workloads only get a higher OOM score than the daemon (absent = auto, total memory less a daemon reserve; 0 = no limit; changes apply on daemon restart)",
            category: "agents",
            ty: SettingType::Number {
                min: Some(0.0),
                max: Some(memory_budget_max_mb()),
            },
            default_value: Some(json!(workload_memory_default_mb())),
            sensitive: false,
            read_only: false,
            token_impact: None,
        },
        number(
            "agents.acpNodeMaxOldSpaceMb",
            "ACP Node heap limit (MB)",
            "V8 --max-old-space-size cap in MB injected via NODE_OPTIONS into Node/Electron ACP provider processes (applies to newly started agent processes; the INTENTD_ACP_NODE_MAX_OLD_SPACE_MB env var overrides this setting)",
            "agents",
            Some(f64::from(intent_core::config::ACP_NODE_MAX_OLD_SPACE_MB_MIN)),
            Some(f64::from(intent_core::config::ACP_NODE_MAX_OLD_SPACE_MB_MAX)),
            f64::from(intent_core::config::DEFAULT_ACP_NODE_MAX_OLD_SPACE_MB),
        ),
        number(
            "agents.maxConcurrentAdapters",
            "Max concurrent one-shot adapters",
            "Daemon-wide cap on concurrently live ephemeral ACP adapters (one-shot completions and model probes). Each costs ~610 MB and holds no agent slot; over-limit calls queue and fail with error.data.code \"adapter-busy\" if their own timeout expires first (changes apply on daemon restart)",
            "agents",
            Some(1.0),
            Some(f64::from(intent_core::config::MAX_CONCURRENT_ADAPTERS_LIMIT)),
            f64::from(intent_core::config::DEFAULT_MAX_CONCURRENT_ADAPTERS),
        ),
        number(
            "agents.maxTopLevelAgents",
            "Max top-level agents",
            "Cap on live top-level (parentless) agents per workspace, enforced on the top-level-create path (ws.agent.create with topLevel: true) as the runaway-spawn guard; user-created agents are never blocked by it (minimum 1; no unlimited value)",
            "agents",
            Some(1.0),
            None,
            f64::from(intent_core::config::DEFAULT_MAX_TOP_LEVEL_AGENTS),
        ),
        number(
            "agents.maxSubAgents",
            "Max sub-agents per parent",
            "Cap on live (non-deleted, non-retired) direct sub-agents per parent agent in a workspace, enforced on delegation and sub-agent creation as a runaway-spawn guard (minimum 1; no unlimited value; applies live, no restart required)",
            "agents",
            Some(1.0),
            None,
            f64::from(intent_core::config::DEFAULT_MAX_SUB_AGENTS),
        ),
        number(
            "agents.maxDelegationDepth",
            "Max delegation depth",
            "Maximum sub-agent delegation depth (0 disables sub-agent delegation, 1 allows children only, 2 allows grandchildren; range 0-10; applies live, no restart required)",
            "agents",
            Some(0.0),
            Some(f64::from(intent_core::config::MAX_DELEGATION_DEPTH_LIMIT)),
            f64::from(intent_core::config::DEFAULT_MAX_DELEGATION_DEPTH),
        ),
        number(
            "agents.idleReapMinutes",
            "Idle reap minutes",
            "Minutes before an idle agent is reaped (0 disables idle reaping)",
            "agents",
            Some(0.0),
            None,
            f64::from(intent_core::config::DEFAULT_IDLE_REAP_MINUTES),
        ),
        number(
            "agents.reportToParentDebounceSeconds",
            "Report-to-parent debounce seconds",
            "Grace window in seconds before an ungrouped child's reportToParent wake is delivered to the parent, so a child that finishes its turn within the window produces one combined wake instead of two (0 disables the debounce — immediate wake; applies live, no restart required)",
            "agents",
            Some(0.0),
            None,
            f64::from(intent_core::config::DEFAULT_REPORT_TO_PARENT_DEBOUNCE_SECONDS),
        ),
        number(
            "agents.historyReplayToolContentChars",
            "History replay tool content chars",
            "Per-block character cap applied to each tool_use input and tool_result output in the recovery replay that rebuilds a lost ACP session; longer bodies are middle-truncated (500-100000; applies live at replay time, no restart required)",
            "agents",
            Some(f64::from(
                intent_core::config::HISTORY_REPLAY_TOOL_CONTENT_CHARS_MIN,
            )),
            Some(f64::from(
                intent_core::config::HISTORY_REPLAY_TOOL_CONTENT_CHARS_MAX,
            )),
            f64::from(intent_core::config::DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS),
        ),
        number(
            "agents.toolPayloadRetentionDays",
            "Tool payload retention days",
            "Stored tool payloads older than this many days are shrunk to the replay preview used by the recovery replay; the full body is deleted and cannot be recovered (0 disables the sweep and keeps full bodies forever; max 3650; applies live at each sweep tick, no restart required)",
            "agents",
            Some(0.0),
            Some(f64::from(
                intent_core::config::TOOL_PAYLOAD_RETENTION_DAYS_MAX,
            )),
            f64::from(intent_core::config::DEFAULT_TOOL_PAYLOAD_RETENTION_DAYS),
        ),
        enumerated(
            "agents.resumeInterruptedOnStart",
            "Resume interrupted agents on start",
            "Whether the daemon resumes interrupted agents at startup when --resume-all is absent: \
             auto resumes only on headless hosts (no display detected), on always resumes, \
             off never resumes; update-triggered restarts always resume regardless of this \
             setting (changes apply on daemon restart)",
            "agents",
            &["auto", "on", "off"],
            "auto",
        ),
        enumerated(
            "agents.permissionPolicy",
            "Tool approvals",
            "How agents' tool permission requests are answered by default: interactive asks you \
             in the chat, allow approves every request, auto approves reads and denies the rest, \
             deny refuses every request. A chat's own setting overrides it, and the \
             INTENTD_PERMISSION_POLICY environment variable overrides this setting. Applies at \
             each agent's next turn; agents on remote machines use remoteAgents.permission. \
             Except under allow, Codex runs in its workspace-write sandbox and asks only to \
             write outside the workspace or use the network",
            "agents",
            &["interactive", "allow", "auto", "deny"],
            "allow",
        ),
        boolean(
            "agents.resumePromptEnabled",
            "Ask before resuming a large conversation",
            "Ask before a message re-sends a large conversation whose prompt cache has expired, \
             and offer to compact it or hand it off first (read by the app)",
            "agents",
            false,
        ),
        number(
            "agents.resumePromptThresholdTokens",
            "Resume prompt threshold (tokens)",
            "Minimum context size in tokens for the resume prompt (10000-10000000; read by the app)",
            "agents",
            Some(f64::from(intent_core::config::CONTEXT_THRESHOLD_TOKENS_MIN)),
            Some(f64::from(intent_core::config::CONTEXT_THRESHOLD_TOKENS_MAX)),
            f64::from(intent_core::config::DEFAULT_CONTEXT_THRESHOLD_TOKENS),
        ),
        boolean(
            "agents.autoCompactEnabled",
            "Auto-compact idle agents",
            "Compact a large idle agent's conversation shortly before its prompt cache expires, \
             so the next message does not re-send the whole context; only for providers whose \
             cache lasts at least 30 minutes (applies live, no restart required)",
            "agents",
            false,
        ),
        number(
            "agents.autoCompactThresholdTokens",
            "Auto-compaction threshold (tokens)",
            "Minimum context size in tokens for auto-compaction (10000-10000000; applies live, no restart required)",
            "agents",
            Some(f64::from(intent_core::config::CONTEXT_THRESHOLD_TOKENS_MIN)),
            Some(f64::from(intent_core::config::CONTEXT_THRESHOLD_TOKENS_MAX)),
            f64::from(intent_core::config::DEFAULT_CONTEXT_THRESHOLD_TOKENS),
        ),
        boolean(
            "agents.turnCompactEnabled",
            "Compact large agents between turns",
            "Compact a Claude Code or Codex agent's conversation at the end of a turn that left \
             it at or above the threshold for its provider, so later turns re-send less \
             (applies live, no restart required)",
            "agents",
            true,
        ),
        number(
            "agents.turnCompactClaudeThresholdTokens",
            "Between-turn compaction threshold for Claude Code (tokens)",
            "Context size in tokens at which a Claude Code agent is compacted between turns (10000-10000000; applies live, no restart required)",
            "agents",
            Some(f64::from(intent_core::config::CONTEXT_THRESHOLD_TOKENS_MIN)),
            Some(f64::from(intent_core::config::CONTEXT_THRESHOLD_TOKENS_MAX)),
            f64::from(intent_core::config::DEFAULT_TURN_COMPACT_CLAUDE_THRESHOLD_TOKENS),
        ),
        number(
            "agents.turnCompactCodexThresholdTokens",
            "Between-turn compaction threshold for Codex (tokens)",
            "Context size in tokens at which a Codex agent is compacted between turns (10000-10000000; applies live, no restart required)",
            "agents",
            Some(f64::from(intent_core::config::CONTEXT_THRESHOLD_TOKENS_MIN)),
            Some(f64::from(intent_core::config::CONTEXT_THRESHOLD_TOKENS_MAX)),
            f64::from(intent_core::config::DEFAULT_TURN_COMPACT_CODEX_THRESHOLD_TOKENS),
        ),
        number(
            "agents.imageRetentionTurns",
            "Image retention (turns)",
            "When a session whose prompt cache has expired is resumed, tool images older than this many user turns are replaced with a short note (0 keeps every image; max 1000)",
            "agents",
            Some(0.0),
            Some(f64::from(intent_core::config::IMAGE_RETENTION_TURNS_MAX)),
            f64::from(intent_core::config::DEFAULT_IMAGE_RETENTION_TURNS),
        ),
        number(
            "events.streamRetentionHours",
            "Event stream retention hours",
            "Hours ephemeral events are retained before the retention sweep (0 disables)",
            "events",
            Some(0.0),
            None,
            72.0,
        ),
        number(
            "scripts.outputRetentionHours",
            "Script output retention hours",
            "Saved script run logs on disk older than this many hours are deleted, except the current run of a running script (0 disables the sweep; max 87600; applies live at each hourly sweep, no restart required)",
            "scripts",
            Some(0.0),
            Some(f64::from(
                intent_core::config::SCRIPT_OUTPUT_RETENTION_HOURS_MAX,
            )),
            f64::from(intent_core::config::DEFAULT_SCRIPT_OUTPUT_RETENTION_HOURS),
        ),
        number(
            "scripts.outputMaxBytesPerRun",
            "Script output max bytes per run",
            "Largest on-disk log kept for one script run; past it the oldest output is dropped (64 KiB-1 GiB; applies to runs started after the change)",
            "scripts",
            Some(bytes_bound(
                intent_core::config::SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MIN,
            )),
            Some(bytes_bound(
                intent_core::config::SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MAX,
            )),
            bytes_bound(intent_core::config::DEFAULT_SCRIPT_OUTPUT_MAX_BYTES_PER_RUN),
        ),
        number(
            "workspaceApi.maxOutputChars",
            "Max workspace API output chars",
            "Max characters of one workspace_api tool result before the output is redirected to a file (0 = unlimited; min 1000 when non-zero)",
            "workspaceApi",
            Some(0.0),
            Some(10_000_000.0),
            25_000.0,
        ),
        boolean(
            "workspaceApi.toonOutput",
            "TOON output",
            "TOON-encode workspace_api tool results (token-efficient) instead of plain JSON",
            "workspaceApi",
            true,
        ),
        // `tokenImpact` annotations: approximate prompt-token cost per toggle,
        // measured on intentd main b6c4fe53 (chars/4, rounded to 2 significant
        // digits). Re-measure when a toggle's prompt/tool surface changes.
        boolean(
            "agentFeatures.backgroundHooks",
            "Background hooks",
            "Expose background hooks (ws.hook.*) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~620 tokens/session"),
        boolean(
            "agentFeatures.hostExec",
            "Host exec",
            "Expose one-shot host command execution (ws.host.exec) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~50 tokens/session"),
        boolean(
            "agentFeatures.scripts",
            "Saved scripts",
            "Expose saved scripts (ws.script.*) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~240 tokens/session"),
        boolean(
            "agentFeatures.terminalAccess",
            "Terminal access",
            "Expose terminal read access (ws.terminal.*) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~50 tokens/session"),
        boolean(
            "agentFeatures.browserAutomation",
            "Browser automation",
            "Expose browser automation (ws.browser.*) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~50 tokens/session"),
        boolean(
            "agentFeatures.desktopControl",
            "Desktop control",
            "Expose consent-based desktop control (ws.desktop.*) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~50 tokens/session"),
        boolean(
            "agentFeatures.richChatBlocks",
            "Rich chat blocks",
            "Include rich chat block guidance (mermaid, ws-block, nav-link) in agent prompts; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~310 tokens/session"),
        boolean(
            "agentFeatures.structuredQuestions",
            "Structured questions",
            "Expose structured questions (ws.app.question.ask) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~180 tokens/session"),
        boolean(
            "agentFeatures.secretRequests",
            "Secret requests",
            "Let top-level agents ask you for secrets (ws.secret.*) that Intent holds in memory and passes only to that agent's ws.host.exec calls; needs Host exec; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~260 tokens/session"),
        boolean(
            "agentFeatures.attentionRequests",
            "Attention requests",
            "Expose attention requests (ws.agent.reportBlocker / ws.agent.requestDiscussion) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~340 tokens/session"),
        boolean(
            "agentFeatures.stateSnapshot",
            "State snapshot",
            "Inject the per-turn agent state snapshot line into turn prompts; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~50 tokens/turn"),
        boolean(
            "agentFeatures.prMonitor",
            "PR monitor",
            "Expose centralized PR monitoring (ws.pr.monitor / ws.pr.unmonitor) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~290 tokens/session"),
        boolean(
            "agentFeatures.taskGraph",
            "Task graph teaching",
            "Teach agents the task-graph workflow (batch delegate, dependsOn/conflictsWith, @@@task fence attributes, unblocked-wake hints); docs/prompt only, APIs always work; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~170 tokens/session + variable per completion wake"),
        boolean(
            "agentFeatures.peerAgents",
            "Top-level agent spawning & retirement",
            "Expose spawning independent top-level agents (ws.agent.create with topLevel: true) and agent-initiated retirement (ws.agent.retire) to agents; applies to new sessions only",
            "agentFeatures",
            true,
        )
        .with_token_impact("~80 tokens/session"),
        boolean(
            "agentFeatures.mcpTools",
            "External MCP tools",
            "Expose external MCP server tools (ws.mcp.*) to agents; enforced server-side on every forwarded call",
            "agentFeatures",
            true,
        )
        .with_token_impact("~170 tokens/session"),
        boolean(
            "agentFeatures.crossWorkspaceSearch",
            "Cross-workspace search",
            "Allow agents to search and read notes and conversations across all workspaces (read-only), and hint them to look across workspaces for relevant information",
            "agentFeatures",
            false,
        )
        .with_token_impact("~100 tokens/session"),
        number(
            "prMonitor.maxPerAgent",
            "PR monitors per agent",
            "Maximum active PR monitors per agent across repositories (1–100). Raise for review orchestrators; the shared scheduler slows polling as inventory grows. Applies immediately to registration and adoption; lowering it preserves existing monitors and same-owner re-registration.",
            "prMonitor",
            Some(1.0),
            Some(100.0),
            5.0,
        ),
        number(
            "prMonitor.debounceSeconds",
            "PR monitor debounce seconds",
            "Quiet window (in seconds) a changed PR must observe before its consolidated wake is delivered (minimum 10)",
            "prMonitor",
            Some(10.0),
            Some(86_400.0),
            60.0,
        ),
        number(
            "prMonitor.pollSeconds",
            "PR monitor poll seconds",
            "Tick cadence (in seconds) of the centralized loop and the active PR poll interval floor (minimum 10). Idle workspaces back off to 2/5/10/15 minutes after 15 minutes/1 hour/6 hours/24 hours without content work; slower configured intervals still apply",
            "prMonitor",
            Some(10.0),
            Some(3_600.0),
            60.0,
        ),
        number(
            "prMonitor.hourlyRequestBudget",
            "PR monitor hourly request budget",
            "Forge calls per hour shared by every background forge job (PR monitor polls, PR refresh and git-root discovery) across all daemon processes: a budget holding a tenth of this (at least 50) refills at this rate, slower while the forge reports too little remaining quota (quotaSharePercent). Each job reserves its cost (a PR poll 3, a PR record read 4, a repository list 40), settles it against the requests it made, and waits when the budget is empty; the PR monitor also stretches its per-PR interval above pollSeconds once PRs × 3 × 3600 / budget exceeds it. On-demand reads are not counted. 1500 is ~30% of GitHub's 5,000/h core quota (minimum 60, maximum 5000)",
            "prMonitor",
            Some(60.0),
            Some(5_000.0),
            1_500.0,
        ),
        number(
            "prMonitor.quotaSharePercent",
            "PR monitor quota share percent",
            "Share of the forge's REMAINING PR-read quota (from shared authoritative probes) the centralized loop may plan to spend before the window resets — the per-PR interval stretches above the hourly-budget cadence once PRs × 3 × secondsToReset would exceed that share of the remaining quota, so the monitor slows down before the shared rate-limit pause has to stop it; never below pollSeconds. A host without the signal uses the hourly budget alone (minimum 1, maximum 100)",
            "prMonitor",
            Some(1.0),
            Some(100.0),
            50.0,
        ),
        number(
            "prCache.maxAgeSeconds",
            "PR cache max age seconds",
            "How old (in seconds) a cached PR read may be and still be served to an on-demand reader (github.pulls.get, ws.pr.snapshot) without a forge call; PR-monitor polls refresh the shared cache (minimum 10, maximum 600)",
            "prCache",
            Some(10.0),
            Some(600.0),
            60.0,
        ),
        boolean(
            "updates.checkOnIdle",
            "Check for updates when idle",
            "Ask the sitter (via SIGUSR2) to check for updates once the daemon has been continuously idle",
            "updates",
            true,
        ),
        number(
            "updates.idleCheckIntervalMinutes",
            "Idle check interval minutes",
            "Minimum spacing (in minutes) between two idle-triggered update checks, also applied from process start (minimum 5)",
            "updates",
            Some(5.0),
            Some(10_080.0),
            60.0,
        ),
        number(
            "updates.idleGraceSeconds",
            "Idle grace seconds",
            "How long (in seconds) the daemon must be continuously idle before it requests an update check (minimum 10)",
            "updates",
            Some(10.0),
            Some(86_400.0),
            120.0,
        ),
        enumerated(
            "remoteAgents.permission",
            "Remote agent permissions",
            "How provider permission prompts of remote agents are answered on this machine, since no client is attached (allowAll, autoByRisk or denyAll)",
            "remoteAgents",
            &["allowAll", "autoByRisk", "denyAll"],
            "allowAll",
        ),
        boolean(
            "remoteAgents.allowHomes",
            "Allow workspace homes",
            "Whether backends this machine is exposed to may keep a workspace's home here: its checkout, terminals and app scripts, run under this account",
            "remoteAgents",
            true,
        ),
        string(
            "remoteAgents.workDir",
            "Runner work directory",
            "Base directory for remote agent checkouts and workspace homes when this machine runs work for another host (empty uses <workspace.worktreesLocation>/w when configured, else ~/.intentd/w; INTENTD_EXECUTOR_WORK_DIR overrides; an explicit path must not overlap the local workspaces directory)",
            "remoteAgents",
            Some(""),
        ),
        number(
            REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS_PATH,
            "Purge idle runner workspaces (days)",
            "Automatically remove idle remote agent checkouts and workspace homes on this machine after this many days to reclaim disk space; a resuming agent recreates the checkout from saved work, re-runs setup, and is notified (0 = off, default 7)",
            "remoteAgents",
            Some(0.0),
            None,
            f64::from(intent_core::settings_file::DEFAULT_REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS),
        ),
        boolean(
            "labs.intentApps",
            "Intent apps (Labs)",
            "Mirror of the desktop app's Intent apps Labs switch, written by the app: while on, the daemon installs and lists the bundled intent-app skill",
            "labs",
            false,
        ),
        enumerated(
            "daemon.mode",
            "Daemon mode",
            "regular runs the full daemon (host); node runs as a runner only (no workspaces, local agents, hooks, scripts or monitors) and serves only the node-mode method list; orchestrator keeps workspaces and the app here but runs every agent on other machines and never starts a provider process here. Changeable only over the local socket; takes effect at the next daemon start. Only upgrades along runner -> orchestrator -> host are allowed (node -> orchestrator, node -> regular, orchestrator -> regular); downgrades are rejected to protect workspaces and in-flight agents. intentd serve --node or --orchestrator selects a mode for one run without changing this",
            "daemon",
            &["regular", "node", "orchestrator"],
            "regular",
        ),
    ]
}

/// The effective `workspace.branchPrefix` (default empty) — prepended to
/// auto-generated workspace branch names (TS `getBranchPrefix` parity).
pub(crate) fn branch_prefix(settings: &SettingsFile) -> String {
    settings.workspace.branch_prefix.clone().unwrap_or_default()
}

/// The effective `workspace.worktreesLocation` (default empty = unset) — the
/// parent directory `workspace.create` provisions new checkouts under.
pub(crate) fn worktrees_location(settings: &SettingsFile) -> String {
    settings
        .workspace
        .worktrees_location
        .clone()
        .unwrap_or_default()
}

/// The effective `remoteAgents.workDir` (empty/unset = `None`) — base directory
/// for remote agent checkouts and workspace homes when this machine acts as a
/// runner.
#[must_use]
pub(crate) fn remote_agents_work_dir(settings: &SettingsFile) -> Option<&str> {
    settings
        .remote_agents
        .work_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// The effective `agents.maxConcurrent` setting: a positive integer sets an
/// explicit cap; 0 (the default) means "auto" (RAM-based cap via
/// `default_process_cap`). The typed schema already rejects negative /
/// out-of-range / garbled values.
#[must_use]
pub fn max_concurrent_agents(settings: &SettingsFile) -> Option<usize> {
    let n = settings.agents.max_concurrent;
    (n > 0).then_some(n as usize)
}

/// The effective `agents.memoryBudgetMb` setting in bytes: a positive value
/// installs the aggregate child-tree memory budget (monorepo#2063); an
/// explicit `0` is off; an absent key (`None`, the default) resolves to the
/// recommended budget derived from `total_memory_bytes`
/// ([`intent_services::recommended_memory_budget_bytes`]).
#[must_use]
pub fn agent_memory_budget_bytes(settings: &SettingsFile, total_memory_bytes: u64) -> Option<u64> {
    match settings.agents.memory_budget_mb {
        None => Some(crate::agent_manager::recommended_memory_budget_bytes(
            total_memory_bytes,
        )),
        Some(0) => None,
        Some(mb) => Some(u64::from(mb) * 1024 * 1024),
    }
}

/// The effective `agents.workloadMemoryMaxMb` setting (intent-hq/intent#9809):
/// absent = auto, explicit `0` = off, positive = MB in bytes.
#[must_use]
pub fn workload_memory_ceiling(settings: &SettingsFile) -> intent_core::workload::Ceiling {
    use intent_core::workload::Ceiling;
    match settings.agents.workload_memory_max_mb {
        None => Ceiling::Auto,
        Some(0) => Ceiling::Off,
        Some(mb) => Ceiling::Bytes(u64::from(mb) * 1024 * 1024),
    }
}

/// Catalog default for `agents.workloadMemoryMaxMb`: the ceiling auto
/// resolves to from this host's RAM (a memory-limited container can lower
/// it further at startup). Clamped to the catalog max like the budget's.
// MiB counts above 2^53 do not occur; loss-free in f64.
#[expect(clippy::cast_precision_loss)]
fn workload_memory_default_mb() -> f64 {
    let total = host_total_memory_bytes();
    let bytes = intent_core::workload::auto_ceiling_bytes(total.unwrap_or(0));
    ((bytes / (1024 * 1024)) as f64).min(memory_budget_max_mb_for(total))
}

/// The effective `agents.maxConcurrentAdapters` setting: the daemon-wide cap
/// on concurrently live ephemeral ACP adapters (monorepo#2062). Unlike
/// `maxConcurrent` there is no "auto" and no unlimited value, so this always
/// yields a usable bound — a `0` that predates the schema bound (or survived a
/// hand-edited file) falls back to the default rather than admitting an
/// unbounded spawn.
#[must_use]
pub fn max_concurrent_adapters(settings: &SettingsFile) -> u32 {
    let n = settings.agents.max_concurrent_adapters;
    if n == 0 {
        intent_core::config::DEFAULT_MAX_CONCURRENT_ADAPTERS
    } else {
        n
    }
}

/// The effective `agents.maxSubAgents` setting: cap on live (non-deleted,
/// non-retired) direct sub-agents per parent agent in a workspace (minimum 1,
/// no unlimited value; read live from the settings snapshot at each call).
#[must_use]
pub fn max_sub_agents(settings: &SettingsFile) -> usize {
    let n = settings.agents.max_sub_agents;
    if n == 0 {
        intent_core::config::DEFAULT_MAX_SUB_AGENTS as usize
    } else {
        n as usize
    }
}

/// The effective `agents.maxDelegationDepth` setting: maximum sub-agent
/// delegation depth (`0` disables sub-agent delegation; bounded to `0..=10`;
/// read live from the settings snapshot at each call, no restart required).
#[must_use]
pub fn max_delegation_depth(settings: &SettingsFile) -> i64 {
    i64::from(settings.agents.max_delegation_depth)
}

/// The effective `agents.reportToParentDebounceSeconds` setting: the grace
/// window before an ungrouped child's `reportToParent` wake is delivered to
/// the parent. `0` disables the debounce (legacy immediate wake), so the
/// value passes through as-is — read live from the settings snapshot at each
/// call, no restart required.
#[must_use]
pub fn report_to_parent_debounce_seconds(settings: &SettingsFile) -> u32 {
    settings.agents.report_to_parent_debounce_seconds
}

/// The effective `agents.historyReplayToolContentChars` setting: the
/// per-block character cap applied to each `tool_use` input and
/// `tool_result` output in the recovery replay. The schema bounds it to
/// 500–100000, so the value passes through as-is — read live from the
/// settings snapshot at replay time, no restart required.
#[must_use]
pub fn history_replay_tool_content_chars(settings: &SettingsFile) -> usize {
    settings.agents.history_replay_tool_content_chars as usize
}

/// Settings path of the idle auto-archive window (PROTOCOL §5.12).
pub(crate) const AUTO_ARCHIVE_IDLE_AFTER_DAYS_PATH: &str = "workspace.autoArchiveIdleAfterDays";

/// Settings path of the repo cache re-clone interval.
pub(crate) const REPO_CACHE_REFRESH_HOURS_PATH: &str = "workspace.repoCacheRefreshHours";

/// Settings path of the automatic purge window (PROTOCOL §5.12).
pub(crate) const PURGE_ARCHIVED_AFTER_DAYS_PATH: &str = "workspace.purgeArchivedAfterDays";

/// The deprecated predecessor of [`PURGE_ARCHIVED_AFTER_DAYS_PATH`]. No
/// catalog entry remains (older clients hide their toggle); the key still
/// parses so [`migrate_auto_retire_setting`] can carry it over, and writes
/// from old clients are tolerated-and-ignored.
pub(crate) const DEPRECATED_AUTO_RETIRE_PATH: &str = "workspace.autoRetireArchivedAfterDays";

/// Settings path of the idle remote runner workspace cleanup window (PROTOCOL §5.12).
pub(crate) const REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS_PATH: &str = "remoteAgents.purgeIdleAfterDays";

/// Day-count settings that must be whole numbers.
const WHOLE_DAY_PATHS: [&str; 3] = [
    AUTO_ARCHIVE_IDLE_AFTER_DAYS_PATH,
    PURGE_ARCHIVED_AFTER_DAYS_PATH,
    REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS_PATH,
];

/// The effective `remoteAgents.purgeIdleAfterDays` setting: `Some(days)` when
/// automatic idle cleanup of remote runner checkouts and workspace homes is on,
/// `None` when `0` (off) — read live from the settings snapshot at each sweep.
#[must_use]
pub fn remote_agents_purge_idle_after_days(settings: &SettingsFile) -> Option<u32> {
    Some(settings.remote_agents.purge_idle_after_days).filter(|days| *days > 0)
}

/// The effective `workspace.autoArchiveIdleAfterDays` setting: `Some(days)`
/// when the idle auto-archive sweep is on, `None` when it is `0` (the
/// default, off) — read live from the settings snapshot at each sweep.
#[must_use]
pub fn auto_archive_idle_after_days(settings: &SettingsFile) -> Option<u32> {
    Some(settings.workspace.auto_archive_idle_after_days).filter(|days| *days > 0)
}

/// The effective `workspace.purgeArchivedAfterDays` setting: `Some(days)`
/// when the automatic purge sweep is on, `None` when the key is absent (or a
/// hand-edited `0`) — read live from the settings snapshot at each sweep.
/// While the new key is unset, a (hand-edited or not yet migrated) legacy
/// `autoRetireArchivedAfterDays` still applies.
#[must_use]
pub fn purge_archived_after_days(settings: &SettingsFile) -> Option<u32> {
    settings
        .workspace
        .purge_archived_after_days
        .or(settings.workspace.auto_retire_archived_after_days)
        .filter(|days| *days > 0)
}

/// One-time boot migration of the deprecated
/// `workspace.autoRetireArchivedAfterDays` to `workspace.purgeArchivedAfterDays`
/// (same value semantics). When only the legacy key is set its value is
/// carried over; when both are set the new key wins. Either way the legacy
/// key is removed from config.toml in the same atomic, comment-preserving
/// [`SettingsRegistry::apply`] batch. A file without the legacy key is never
/// rewritten. A failed rewrite is logged and skipped: the file stays intact
/// and the purge sweep keeps honoring the legacy key, so the next boot
/// retries.
pub fn migrate_auto_retire_setting(registry: &SettingsRegistry) {
    let snapshot = registry.snapshot();
    let workspace = &snapshot.effective.workspace;
    let Some(legacy) = workspace.auto_retire_archived_after_days else {
        return;
    };
    let carried = workspace.purge_archived_after_days.is_none() && legacy > 0;
    let mut changes: Vec<(String, Value)> = Vec::with_capacity(2);
    if carried {
        changes.push((PURGE_ARCHIVED_AFTER_DAYS_PATH.to_string(), json!(legacy)));
    }
    changes.push((DEPRECATED_AUTO_RETIRE_PATH.to_string(), Value::Null));
    if let Err(e) = registry.apply(&changes) {
        tracing::warn!(
            error = %e,
            "failed to migrate workspace.autoRetireArchivedAfterDays to \
             workspace.purgeArchivedAfterDays; continuing (next boot retries)"
        );
        return;
    }
    if carried {
        tracing::info!(
            days = legacy,
            "migrated workspace.autoRetireArchivedAfterDays to workspace.purgeArchivedAfterDays"
        );
    } else {
        tracing::info!(
            "removed deprecated workspace.autoRetireArchivedAfterDays from config.toml; \
             the already-set workspace.purgeArchivedAfterDays wins"
        );
    }
}

/// The effective auto-compaction settings (`agents.autoCompactEnabled`,
/// `agents.autoCompactThresholdTokens`): `Some(threshold)` when on, `None`
/// when off. Read live at each scheduler tick.
#[must_use]
pub fn auto_compact_threshold(settings: &SettingsFile) -> Option<u64> {
    settings
        .agents
        .auto_compact_enabled
        .then(|| u64::from(settings.agents.auto_compact_threshold_tokens))
}

/// The context size at which `provider` / `model` is compacted between turns
/// (`agents.turnCompactEnabled` and the threshold of the provider's family),
/// or `None` when the setting is off or the provider is not Claude Code or
/// Codex. Read live at each turn boundary.
#[must_use]
pub fn turn_compact_threshold(
    settings: &SettingsFile,
    provider: &str,
    model: Option<&str>,
) -> Option<u64> {
    let agents = &settings.agents;
    if !agents.turn_compact_enabled {
        return None;
    }
    intent_providers::turn_compact_family(provider, model).map(|family| {
        u64::from(match family {
            intent_providers::TurnCompactFamily::Claude => {
                agents.turn_compact_claude_threshold_tokens
            }
            intent_providers::TurnCompactFamily::Codex => {
                agents.turn_compact_codex_threshold_tokens
            }
        })
    })
}

/// The retired `workspaceApi.maxOutputChars` default. The generated
/// `config.toml` spelled it out, so an install that never chose a value still
/// has it on disk.
const RETIRED_MAX_OUTPUT_CHARS_DEFAULT: u32 = 100_000;

/// Marks [`migrate_max_output_chars_default`] as done in the `settings` table.
const MAX_OUTPUT_CHARS_MIGRATED_KEY: &str = "migrations.workspaceApiMaxOutputCharsDefault";

/// One-time boot migration for the lower `workspaceApi.maxOutputChars`
/// default: a `config.toml` that still holds the retired default is unset, so
/// the current one applies. It runs once per store, so a person who later
/// sets the old value keeps it.
///
/// # Errors
///
/// Returns the store error of the marker read or write.
pub async fn migrate_max_output_chars_default(
    registry: &SettingsRegistry,
    store: &Store,
) -> Result<()> {
    const PATH: &str = "workspaceApi.maxOutputChars";
    if store
        .get_setting(MAX_OUTPUT_CHARS_MIGRATED_KEY)
        .await?
        .is_some()
    {
        return Ok(());
    }
    let snapshot = registry.snapshot();
    if registry.origin(PATH) == Some(crate::settings_registry::SettingOrigin::File)
        && snapshot.effective.workspace_api.max_output_chars == RETIRED_MAX_OUTPUT_CHARS_DEFAULT
    {
        if let Err(e) = registry.apply(&[(PATH.to_string(), Value::Null)]) {
            tracing::warn!(
                error = %e,
                "failed to lower the retired workspaceApi.maxOutputChars default; continuing (next boot retries)"
            );
            return Ok(());
        }
        tracing::info!(
            "workspaceApi.maxOutputChars held the retired default; the new default applies"
        );
    }
    store
        .set_setting(MAX_OUTPUT_CHARS_MIGRATED_KEY, "true")
        .await
}

/// The effective `agents.toolPayloadRetentionDays` setting: `Some(days)` when
/// the payload retention sweep is enabled, `None` when it is `0` (keep full
/// tool bodies forever, today's behaviour) — read live from the settings
/// snapshot at each sweep tick, no restart required.
#[must_use]
pub fn tool_payload_retention_days(settings: &SettingsFile) -> Option<u32> {
    let days = settings.agents.tool_payload_retention_days;
    (days > 0).then_some(days)
}

/// One-time boot import of legacy `config.toml` keys back into the `SQLite`
/// `settings` table (import-or-discard-and-strip). The registry's load
/// tolerated the [`intent_core::settings_file::LEGACY_SETTINGS_PATHS`] keys
/// and captured their values; here each captured value is persisted to `SQLite`
/// when it matches its catalog definition (overwriting any existing row —
/// the file value is the user's most recent intent) or discarded with a
/// warning when it does not (all current legacy keys — `[ai]`,
/// `server.listenMode`, `model.workspaceOverrides`, `workspace.autoFetch`,
/// `[backgroundAgents]` — are retired without a catalog entry, so they are
/// discarded; the `[backgroundAgents]` values are carried over into
/// `quickActions.*` beforehand by [`migrate_quick_action_settings`]), and the
/// keys are then stripped from the file with a comment-preserving rewrite.
/// Nothing is stripped when a
/// `SQLite` write fails, so the next boot retries the import. The strip itself
/// is best-effort: once the values are safely in `SQLite`, a failed file
/// rewrite (read-only file, perms, full disk) is logged and startup continues
/// — the next boot re-runs the import, which idempotently overwrites the same
/// rows and retries the strip. Returns the stripped paths (empty when the
/// file had no legacy keys or the rewrite failed).
///
/// # Errors
///
/// Returns `Error::Internal` if encoding a legacy value or persisting it to the store fails.
pub async fn import_legacy_settings(
    registry: &SettingsRegistry,
    store: &Store,
) -> Result<Vec<String>> {
    let legacy = registry.legacy_values();
    if legacy.is_empty() {
        return Ok(Vec::new());
    }
    for (path, value) in &legacy {
        let Some(def) = find_definition(path) else {
            tracing::warn!(
                path,
                "legacy config.toml key has no catalog entry; discarding"
            );
            continue;
        };
        if let Err(e) = def.validate(value) {
            tracing::warn!(path, error = %e, "legacy config.toml value is invalid; discarding");
            continue;
        }
        let raw = serde_json::to_string(value)
            .map_err(|e| Error::Internal(format!("encode legacy setting {path} failed: {e}")))?;
        store.set_setting(path, &raw).await?;
        tracing::info!(path, "imported legacy config.toml key into SQLite");
    }
    let stripped = match registry.strip_legacy() {
        Ok(stripped) => stripped,
        Err(e) => {
            tracing::warn!(
                error = %e,
                "failed to strip legacy keys from config.toml; continuing with imported values (next boot retries)"
            );
            Vec::new()
        }
    };
    if !stripped.is_empty() {
        tracing::info!(?stripped, "stripped legacy keys from config.toml");
    }
    Ok(stripped)
}

/// One-time boot carry-over of the renamed `[backgroundAgents]` table into
/// `quickActions.*` (monorepo#1729). The registry's load captured the whole
/// legacy table; each of its `defaultModel` / `typeOverrides` /
/// `providerSettings` members is written to the matching `quickActions.*` key
/// **only** when that key is still at its schema default, so an already-
/// migrated (or deliberately re-picked) value is never clobbered. Runs before
/// [`import_legacy_settings`], which then discards and strips the legacy
/// table. A file with no `[backgroundAgents]` table is a no-op.
///
/// Each member is applied on its own: `apply` validates a batch atomically, so
/// batching them would let one malformed legacy value (say `defaultModel = 1`)
/// discard the valid siblings the same boot that strips the legacy table. A
/// member that fails the typed schema is skipped with a warning and the rest
/// still carry over.
///
/// Returns `false` when a member's write failed (not its validation): the
/// legacy table must then stay in the file so the next boot retries. A write
/// that keeps failing keeps the legacy keys, with a warning at each boot.
#[must_use]
pub fn migrate_quick_action_settings(registry: &SettingsRegistry) -> bool {
    const MEMBERS: [&str; 3] = ["defaultModel", "typeOverrides", "providerSettings"];
    let Some(legacy) = registry.legacy_values().get("backgroundAgents").cloned() else {
        return true;
    };
    let Some(table) = legacy.as_object() else {
        tracing::warn!("legacy [backgroundAgents] is not a table; discarding");
        return true;
    };
    let mut complete = true;
    let mut migrated: Vec<String> = Vec::new();
    let unknown: Vec<&str> = table
        .keys()
        .map(String::as_str)
        .filter(|k| !MEMBERS.contains(k))
        .collect();
    if !unknown.is_empty() {
        tracing::warn!(
            members = ?unknown,
            "legacy [backgroundAgents] members have no quickActions.* counterpart; dropping"
        );
    }
    for member in MEMBERS {
        let Some(value) = table.get(member) else {
            continue;
        };
        let path = format!("quickActions.{member}");
        if registry.origin(&path) != Some(SettingOrigin::Default) {
            tracing::debug!(path, "quick-action key already set; keeping current value");
            continue;
        }
        match registry.apply(&[(path.clone(), value.clone())]) {
            Ok(_) => migrated.push(path),
            Err(Error::InvalidParams(e)) => {
                tracing::warn!(path, error = %e, "legacy [backgroundAgents] member is invalid; discarding");
            }
            Err(e) => {
                tracing::warn!(path, error = %e, "failed to migrate legacy [backgroundAgents] member; next boot retries");
                complete = false;
            }
        }
    }
    if !migrated.is_empty() {
        tracing::info!(
            paths = ?migrated,
            "migrated legacy [backgroundAgents] into quickActions.*"
        );
    }
    complete
}

/// Action types that inherited the shared quick action model and effort.
/// `walkthrough` has no settings row but resolves through the same chain.
const QUICK_ACTION_SHARED_TYPES: [&str; 4] = ["commit", "pr", "review", "walkthrough"];

/// Copy a shared quick action value into each action type whose own value
/// is blank or absent.
fn fold_shared_into_actions(map: &mut serde_json::Map<String, Value>, shared: &str) {
    for key in QUICK_ACTION_SHARED_TYPES {
        let blank = map
            .get(key)
            .and_then(Value::as_str)
            .is_none_or(|v| v.trim().is_empty());
        if blank {
            map.insert(key.to_string(), Value::String(shared.to_string()));
        }
    }
}

/// The bare model a shared value names for `provider`. A legacy compound
/// value counts only when its prefix is `provider` (or the base provider of a
/// profile) and its remainder is a bare id: the per-action keys accept bare
/// ids only, so a model of another provider is dropped.
fn shared_model_for(value: &str, provider: Option<&str>) -> Option<String> {
    let value = value.trim();
    let model = match value.split_once(':') {
        None => value,
        Some((prefix, rest)) => {
            let own = provider.map(intent_providers::base_provider_id) == Some(prefix.trim());
            let rest = rest.trim();
            if !own || rest.contains(':') {
                return None;
            }
            rest
        }
    };
    (!model.is_empty()).then(|| model.to_string())
}

fn nonblank_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
}

/// Fold one provider snapshot bag (`quickActions.providerSettings.<id>`).
/// Returns whether the bag changed.
fn fold_quick_action_snapshot(bag: &mut serde_json::Map<String, Value>, provider: &str) -> bool {
    let model = bag
        .get("defaultModel")
        .and_then(Value::as_str)
        .map(str::to_string);
    let effort = bag
        .get("defaultReasoningEffort")
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut changed = false;
    if let Some(raw) = model.filter(|m| !m.is_empty()) {
        let folded = shared_model_for(&raw, Some(provider));
        if folded.is_none() {
            tracing::warn!(
                model = raw.as_str(),
                provider,
                "provider snapshot's shared quick action model names another \
                 provider; dropping it"
            );
        }
        if let Some(shared) = folded {
            let entry = bag
                .entry("typeOverrides")
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            if let Some(map) = entry.as_object_mut() {
                fold_shared_into_actions(map, &shared);
            }
        }
        bag.insert("defaultModel".to_string(), Value::String(String::new()));
        changed = true;
    }
    if let Some(raw) = effort.filter(|e| !e.is_empty()) {
        if let Some(shared) = nonblank_str(Some(&Value::String(raw))) {
            let entry = bag
                .entry("typeReasoningEffortOverrides")
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            if let Some(map) = entry.as_object_mut() {
                fold_shared_into_actions(map, &shared);
            }
        }
        bag.insert(
            "defaultReasoningEffort".to_string(),
            Value::String(String::new()),
        );
        changed = true;
    }
    changed
}

/// One-time boot migration of the deprecated shared quick action model and
/// effort (`quickActions.defaultModel` / `defaultReasoningEffort`). Each
/// action type that inherited a shared value gets it as its own
/// (`typeOverrides` / `typeReasoningEffortOverrides`), so no quick action
/// changes model or effort at upgrade; then both shared keys are removed from
/// `config.toml`. The same fold runs on every provider snapshot in
/// `quickActions.providerSettings`, so a later provider switch restores
/// per-action values too. A compound shared model keeps only a bare id of its
/// own provider. Runs after [`migrate_quick_action_settings`], which can
/// carry a legacy `[backgroundAgents]` default into the shared key. A file
/// without a shared value or snapshot default is never rewritten. A failed
/// rewrite is logged and skipped; the next boot retries.
pub fn migrate_quick_action_shared_default(registry: &SettingsRegistry) {
    let model = nonblank_str(registry.get("quickActions.defaultModel").as_ref());
    let effort = nonblank_str(registry.get("quickActions.defaultReasoningEffort").as_ref());
    // `providers.active` is still set when its carry-over into
    // `model.defaultProvider` has not succeeded; it names the same provider.
    let provider = nonblank_str(registry.get("model.defaultProvider").as_ref())
        .or_else(|| nonblank_str(registry.get(DEPRECATED_ACTIVE_PROVIDER_PATH).as_ref()));
    let mut changes: Vec<(String, Value)> = Vec::new();
    if let Some(raw) = &model {
        let folded = shared_model_for(raw, provider.as_deref());
        if folded.is_none() {
            tracing::warn!(
                model = raw.as_str(),
                provider = provider.as_deref(),
                "shared quick action model names another provider; dropping it \
                 (per-action models accept bare ids only)"
            );
        }
        if let Some(shared) = folded {
            let mut map = registry
                .get("quickActions.typeOverrides")
                .and_then(|v| v.as_object().cloned())
                .unwrap_or_default();
            fold_shared_into_actions(&mut map, &shared);
            changes.push(("quickActions.typeOverrides".to_string(), Value::Object(map)));
        }
    }
    if let Some(shared) = &effort {
        let mut map = registry
            .get("quickActions.typeReasoningEffortOverrides")
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        fold_shared_into_actions(&mut map, shared);
        changes.push((
            "quickActions.typeReasoningEffortOverrides".to_string(),
            Value::Object(map),
        ));
    }
    if let Some(mut snapshots) = registry
        .get("quickActions.providerSettings")
        .and_then(|v| v.as_object().cloned())
    {
        let mut folded_any = false;
        for (id, bag) in &mut snapshots {
            if let Some(bag) = bag.as_object_mut() {
                folded_any |= fold_quick_action_snapshot(bag, id);
            }
        }
        if folded_any {
            changes.push((
                "quickActions.providerSettings".to_string(),
                Value::Object(snapshots),
            ));
        }
    }
    for path in DEPRECATED_QUICK_ACTION_SHARED_PATHS {
        if registry.origin(path) != Some(SettingOrigin::Default) {
            changes.push(((*path).to_string(), Value::Null));
        }
    }
    if changes.is_empty() {
        return;
    }
    if let Err(e) = registry.apply(&changes) {
        tracing::warn!(
            error = %e,
            "failed to fold the shared quick action default into each action; \
             continuing (next boot retries)"
        );
        return;
    }
    tracing::info!(
        model = model.as_deref(),
        effort = effort.as_deref(),
        "copied the shared quick action default into each action and removed it \
         from config.toml"
    );
}

/// One-time boot migration of the deprecated `providers.active` OUT of
/// `config.toml`: when the file still carries the legacy key, its value is
/// carried over into `model.defaultProvider` (which superseded it as the
/// default-provider key; provider resolution never consults
/// `providers.active` anymore) and the key is removed from the file with a
/// comment-preserving rewrite. Without the carry-over an upgraded
/// installation whose config only carries the legacy key would derive NO
/// default provider and get self-healed to a registry-order pick — silently
/// switching the user's configured provider.
///
/// The value carries over only when it names a registered provider
/// (whitespace-trimmed) AND `model.defaultProvider` is still unset — an
/// already-set target always wins, and a blank or unregistered value is
/// dropped with the key (nothing is invented). Either way the legacy key is
/// removed and a one-time INFO log records what happened; a file without the
/// key is never rewritten (the read path stays rewrite-free). Both writes go
/// through [`SettingsRegistry::apply`] in one atomic batch, so the raw
/// document, typed file, and effective snapshot stay in sync — origin
/// tracking and `settings.reset` behave as if the key was never set. A failed
/// rewrite is logged and skipped; the next boot retries.
pub fn migrate_active_provider_setting(registry: &SettingsRegistry) {
    let Some(active) = registry
        .get("providers.active")
        .and_then(|v| v.as_str().map(str::trim).map(str::to_string))
    else {
        return;
    };
    let target_set = registry
        .get("model.defaultProvider")
        .and_then(|v| v.as_str().map(str::trim).map(str::to_string))
        .is_some_and(|v| !v.is_empty());
    let carried = if target_set || active.is_empty() {
        None
    } else {
        intent_providers::find_provider(&active)
            .map(|_| intent_providers::provider_config(&active).id)
    };
    let mut changes: Vec<(String, Value)> = Vec::with_capacity(2);
    if let Some(canonical) = carried {
        changes.push((
            "model.defaultProvider".to_string(),
            Value::String(canonical.to_string()),
        ));
    }
    changes.push(("providers.active".to_string(), Value::Null));
    if let Err(e) = registry.apply(&changes) {
        tracing::warn!(
            error = %e,
            "failed to migrate deprecated providers.active out of config.toml; \
             continuing (next boot retries)"
        );
        return;
    }
    if let Some(canonical) = carried {
        tracing::info!(
            provider = canonical,
            "migrated deprecated providers.active into model.defaultProvider \
             and removed it from config.toml"
        );
    } else if target_set {
        tracing::info!(
            value = active,
            "removed deprecated providers.active from config.toml; the \
             already-set model.defaultProvider wins"
        );
    } else if active.is_empty() {
        tracing::info!(
            "removed deprecated providers.active from config.toml; the value \
             was blank, so nothing was carried over to model.defaultProvider"
        );
    } else {
        tracing::info!(
            value = active,
            "removed deprecated providers.active from config.toml; the value \
             names no registered provider, so nothing was carried over to \
             model.defaultProvider"
        );
    }
}

/// One-time boot cleanup of stale `SQLite` rows for retired settings. The
/// per-workspace override blob (`model.workspaceOverrides`, monorepo#1000)
/// and the `CoW` checkout preference (`workspace.cowIsolation`) no longer
/// have a catalog entry or any reader; delete their rows so stale state
/// cannot resurface if a key ever returns. Idempotent — deleting an absent
/// row is a no-op.
///
/// # Errors
///
/// Returns `Error::Internal` if deleting the settings row fails.
pub async fn cleanup_retired_settings(store: &Store) -> Result<()> {
    for path in [RETIRED_WORKSPACE_OVERRIDES_PATH, RETIRED_COW_ISOLATION_PATH] {
        if store.delete_setting(path).await? {
            tracing::info!(path, "deleted stale settings row for retired setting");
        }
    }
    Ok(())
}

/// One-time boot migration for the `voice.vocabulary` default trim: a stored
/// row that exactly matches the retired 17-term seed default (order-sensitive)
/// only ever persisted the old default, so it is deleted and the catalog
/// default (`["Intent"]`) applies again. Any other stored value — a
/// user-modified list, or even a malformed blob — is never touched.
/// Idempotent — an absent or non-matching row is a no-op.
///
/// # Errors
///
/// Returns `Error::Internal` if reading or deleting the stored setting fails.
pub async fn migrate_default_vocabulary(store: &Store) -> Result<()> {
    let Some(raw) = store.get_setting(VOICE_VOCABULARY_PATH).await? else {
        return Ok(());
    };
    let legacy = json!(crate::voice_ops::LEGACY_DEFAULT_VOCABULARY);
    if matches!(serde_json::from_str::<Value>(&raw), Ok(value) if value == legacy) {
        store.delete_setting(VOICE_VOCABULARY_PATH).await?;
        tracing::info!(
            path = VOICE_VOCABULARY_PATH,
            "deleted stored voice.vocabulary matching the retired 17-term default; the new default applies"
        );
    }
    Ok(())
}

/// Normalize a registry-read value for the wire: `Number`-typed settings are
/// reported as floats (`5181.0`), matching the numeric shape the catalog
/// defaults always had, so clients see one shape regardless of origin.
pub(crate) fn wire_value(def: &SettingDefinition, value: Value) -> Value {
    match def.ty {
        SettingType::Number { .. } => match value.as_f64() {
            Some(n) => json!(n),
            None => value,
        },
        _ => value,
    }
}

/// Coerce a validated wire value for the typed registry schema: whole-valued
/// floats become integers so `u16`/`u32` fields (e.g. `server.port`) accept
/// the `5182.0` shape JSON clients commonly send. Float fields re-accept
/// integers via the schema's lenient deserializer.
// The `n.abs() <= i64::MAX as f64` guard bounds the float→int cast; the
// i64::MAX→f64 comparison constant rounding up by one ULP is harmless here.
#[expect(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
pub(crate) fn registry_value(def: &SettingDefinition, value: &Value) -> Value {
    if let SettingType::Number { .. } = def.ty {
        if let Some(n) = value.as_f64() {
            if n.is_finite() && n.fract() == 0.0 && n.abs() <= i64::MAX as f64 {
                return json!(n as i64);
            }
        }
    }
    value.clone()
}

/// Stateless executor for the `settings.*` namespace over a [`Store`] +
/// [`AsyncSecretStore`] + optional [`SettingsRegistry`]. Construct one per
/// call from the long-lived `Services`. When the registry is wired (the
/// production composition root always wires it), the TOML-backed
/// [`KNOWN_PATHS`] keys read from and write through the registry
/// (`config.toml`); without it, every non-secret key keeps the legacy
/// `SQLite` path (read-only test wiring).
pub(crate) struct SettingsService<'a> {
    repository_write: Option<Arc<RepositorySettingsWrite>>,
    operation_secrets: Option<AsyncSecretStore>,
    store: &'a Store,
    secrets: &'a AsyncSecretStore,
    registry: Option<&'a SettingsRegistry>,
}

/// Failure evidence from the existing ordinary-settings writer. This describes
/// only file/database effects; secret and runtime compensation retain their own
/// owners. An attempted asynchronous database write cannot attest no effect.
pub(crate) enum NonSecretSettingsFailure {
    NoEffect(Error),
    Indeterminate(Error),
}

impl NonSecretSettingsFailure {
    pub(crate) fn no_effect(&self) -> bool {
        matches!(self, Self::NoEffect(_))
    }

    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::NoEffect(error) | Self::Indeterminate(error) => error,
        }
    }
}

/// Settings readers/writers of one secret wait for its whole mutation,
/// including compensation and publication, without owning the global gate.
/// The catalog bounds the map; sorted acquisition also orders mixed batches.
pub(crate) struct SecretSettingsGates(
    std::collections::BTreeMap<&'static str, Arc<tokio::sync::RwLock<()>>>,
);

impl Default for SecretSettingsGates {
    fn default() -> Self {
        Self(
            definitions()
                .into_iter()
                .filter(|def| def.sensitive)
                .map(|def| (def.path, Arc::new(tokio::sync::RwLock::new(()))))
                .collect(),
        )
    }
}

impl SecretSettingsGates {
    pub(crate) async fn write(
        &self,
        paths: &[&str],
    ) -> Vec<tokio::sync::OwnedRwLockWriteGuard<()>> {
        let mut guards = Vec::new();
        for (path, gate) in &self.0 {
            if paths.contains(path) {
                guards.push(gate.clone().write_owned().await);
            }
        }
        guards
    }

    pub(crate) async fn read(
        &self,
        path: Option<&str>,
    ) -> Vec<tokio::sync::OwnedRwLockReadGuard<()>> {
        // A list needs all credentials, but must not keep earlier locks while
        // waiting for a later one: that would let a parked account indirectly
        // block unrelated secret updates. The revision gate is taken AFTER
        // this succeeds, so a waiting snapshot cannot queue ahead of commits.
        loop {
            let mut guards = Vec::new();
            let mut blocked = None;
            for (key, gate) in &self.0 {
                if path.is_some_and(|path| path != *key) {
                    continue;
                }
                if let Ok(guard) = gate.clone().try_read_owned() {
                    guards.push(guard);
                } else {
                    blocked = Some(gate);
                    break;
                }
            }
            let Some(gate) = blocked else {
                return guards;
            };
            drop(guards);
            drop(gate.read().await);
        }
    }
}

#[derive(Default)]
pub(crate) struct SecretSettingsUpdate {
    repository_write: Option<Arc<RepositorySettingsWrite>>,
    applied: Vec<(usize, Value)>,
    /// The value each account held before this batch first wrote it: the
    /// written settings and their forge siblings.
    prior: Vec<(String, Option<String>)>,
    /// The values this batch stored per written setting (a timed-out write
    /// may land after a later one). A rollback restores a setting and its
    /// siblings only while the setting still holds one of them, so a newer
    /// write (another process's included) stands.
    written: Vec<(String, Vec<String>)>,
    github_generation: Option<u64>,
}

fn is_github_credential(path: &str) -> bool {
    path == crate::github_auth_ops::SECRET_ACCOUNT
        || path == crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT
}

impl SecretSettingsUpdate {
    fn record_written(&mut self, path: &str, value: &str) {
        match self.written.iter_mut().find(|(p, _)| p == path) {
            Some((_, values)) => {
                if !values.iter().any(|v| v == value) {
                    values.push(value.to_owned());
                }
            }
            None => self.written.push((path.to_owned(), vec![value.to_owned()])),
        }
    }

    pub(crate) fn merge_applied(&self, mut ordinary: Vec<(usize, Value)>) -> Vec<Value> {
        ordinary.extend(self.applied.iter().cloned());
        ordinary.sort_by_key(|(index, _)| *index);
        ordinary.into_iter().map(|(_, entry)| entry).collect()
    }

    /// Restore completed writes only. A failed write's own settlement/rollback
    /// stays in `store_secret_and_clear_siblings`; never add its unknown-state
    /// accounts to this ledger.
    pub(crate) async fn rollback(&self, secrets: &AsyncSecretStore) -> bool {
        let operation = self
            .repository_write
            .as_ref()
            .map(|write| secrets.with_repository_write(write.clone()));
        let secrets = operation.as_ref().unwrap_or(secrets);
        let mut failed = false;
        for github in [true, false] {
            // Never hold GitHub ownership across another account's backend
            // wait. The version check and all sibling restores are atomic
            // with respect to revoke and device authorization persistence.
            let _github_guard = if github {
                if !self
                    .prior
                    .iter()
                    .any(|(path, _)| is_github_credential(path))
                {
                    continue;
                }
                let Some(generation) = self.github_generation else {
                    continue;
                };
                match secrets.github_mutation().await {
                    Ok(mut guard) if *guard == generation => {
                        *guard += 1;
                        Some(guard)
                    }
                    Ok(_) => continue,
                    Err(error) => {
                        secrets.quarantine_forge_credential(
                            ForgeCredentialGroup::Github,
                            format!(
                                "settings.update GitHub rollback could not acquire credential ownership: {error}"
                            ),
                        );
                        tracing::error!(%error, "settings.update GitHub rollback could not acquire credential ownership");
                        failed = true;
                        continue;
                    }
                }
            } else {
                None
            };
            for (path, written) in self
                .written
                .iter()
                .filter(|(path, _)| is_github_credential(path) == github)
            {
                let restore: Vec<_> = std::iter::once(path.as_str())
                    .chain(forge_token_secret_siblings(path).iter().copied())
                    .filter_map(|account| self.prior.iter().find(|(p, _)| p == account))
                    .cloned()
                    .collect();
                match secrets
                    .restore_if_unchanged(path, written.clone(), restore)
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => tracing::info!(
                        path,
                        "settings.update secret rollback skipped: a newer write replaced this one"
                    ),
                    Err(error) => {
                        if let Some(group) = ForgeCredentialGroup::for_account(path) {
                            secrets.quarantine_forge_credential(
                                group,
                                format!(
                                    "settings.update secret rollback failed for {path}: {error}"
                                ),
                            );
                        }
                        tracing::error!(path, %error, "settings.update secret rollback failed");
                        failed = true;
                    }
                }
            }
        }
        failed
    }

    async fn compensate_error(&self, secrets: &AsyncSecretStore, error: Error) -> Error {
        if self.rollback(secrets).await {
            Error::Internal(format!(
                "settings.update failed ({error}), and secret rollback was incomplete (see logs)"
            ))
        } else {
            error
        }
    }
}

impl<'a> SettingsService<'a> {
    pub(crate) fn new(
        store: &'a Store,
        secrets: &'a AsyncSecretStore,
        registry: Option<&'a SettingsRegistry>,
    ) -> Self {
        Self {
            store,
            secrets,
            registry,
            repository_write: None,
            operation_secrets: None,
        }
    }

    pub(crate) fn with_repository_write(
        mut self,
        write: Option<Arc<RepositorySettingsWrite>>,
    ) -> Self {
        self.operation_secrets = write
            .as_ref()
            .map(|write| self.secrets().with_repository_write(write.clone()));
        self.repository_write = write;
        self
    }

    fn secrets(&self) -> &AsyncSecretStore {
        self.operation_secrets.as_ref().unwrap_or(self.secrets)
    }

    /// The registry serving `path`, when it is a TOML-backed key and the
    /// registry is wired. `None` falls back to the legacy `SQLite` path.
    fn registry_for(&self, path: &str) -> Option<&'a SettingsRegistry> {
        self.registry.filter(|_| KNOWN_PATHS.contains(&path))
    }

    /// The wire `origin` for a TOML-backed key (`default` | `file` | `flag`),
    /// or `None` for secrets / SQLite-backed keys (no origin on the wire).
    pub(crate) fn origin_for(&self, path: &str) -> Option<&'static str> {
        self.registry_for(path)
            .and_then(|reg| reg.origin(path))
            .map(|o| o.as_str())
    }

    /// The current value for a **non-secret** definition: TOML-backed keys
    /// read the registry's effective snapshot (defaults ⊕ file ⊕ pins);
    /// SQLite-backed keys read the DB, falling back to the default.
    async fn non_secret_value(&self, def: &SettingDefinition) -> Value {
        if let Some(reg) = self.registry_for(def.path) {
            return wire_value(def, reg.get(def.path).unwrap_or(Value::Null));
        }
        match self.store.get_setting(def.path).await {
            Ok(Some(raw)) => serde_json::from_str(&raw).unwrap_or(Value::Null),
            _ => def.default_value.clone().unwrap_or(Value::Null),
        }
    }

    /// The current value for a definition: sensitive settings are **redacted**
    /// (placeholder when present, `null` when absent — never plaintext);
    /// non-secret settings come from the registry/DB, falling back to the
    /// default. Best-effort: load errors (timeout/backing failure) treated as
    /// absent for display.
    async fn current_value(&self, def: &SettingDefinition) -> Value {
        if def.sensitive {
            match self.secrets().load(def.path).await {
                Ok(Some(_)) => json!(REDACTED_PLACEHOLDER),
                Ok(None) | Err(_) => Value::Null,
            }
        } else {
            self.non_secret_value(def).await
        }
    }

    /// `settings.list` → `{ settings: SettingDefinitionWithValue[] }` (§5.12).
    ///
    /// Sensitive-setting presence probes go through [`AsyncSecretStore`], whose
    /// per-account bounded timeout, single-flight, and TTL cache mean each
    /// probe returns within one secret-store budget. The probes are polled via
    /// `tokio::select!` on all `load` futures concurrently through a `join!`
    /// analog so a stalled account never blocks the others.
    pub(crate) async fn list(&self) -> Result<Value> {
        // Drive every load future concurrently on the current task: a single
        // stalled account never blocks the others because `join_all_pinned`
        // polls every future on each wake-up. Best-effort: errors treated as absent.
        type LoadFuture<'a> = std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Option<String>>> + Send + 'a>,
        >;
        let defs = definitions();
        let sensitive: Vec<&'static str> = defs
            .iter()
            .filter(|d| d.sensitive)
            .map(|d| d.path)
            .collect();
        let futs: Vec<LoadFuture<'_>> = sensitive
            .iter()
            .map(|path| {
                let fut = self.secrets().load(path);
                Box::pin(fut) as LoadFuture<'_>
            })
            .collect();
        let results = join_all_pinned(futs).await;
        let mut presence: HashMap<&'static str, bool> = HashMap::with_capacity(sensitive.len());
        for (path, result) in sensitive.into_iter().zip(results) {
            presence.insert(path, result.ok().flatten().is_some());
        }

        let mut out = Vec::with_capacity(defs.len());
        for def in &defs {
            let value = if def.sensitive {
                if presence.get(def.path).copied().unwrap_or(false) {
                    json!(REDACTED_PLACEHOLDER)
                } else {
                    Value::Null
                }
            } else {
                self.non_secret_value(def).await
            };
            let mut obj = def.definition_json();
            if let Some(map) = obj.as_object_mut() {
                map.insert("value".into(), value);
                if let Some(origin) = self.origin_for(def.path) {
                    map.insert("origin".into(), json!(origin));
                }
            }
            out.push(obj);
        }
        Ok(json!({ "settings": out }))
    }

    /// `settings.get` → `{ path, value, definition }` (+ `origin` for
    /// TOML-backed keys: `default` | `file` | `flag`); unknown path → `-32602`.
    pub(crate) async fn get(&self, path: &str) -> Result<Value> {
        let def = find_definition(path)
            .ok_or_else(|| Error::InvalidParams(format!("unknown setting: {path}")))?;
        let value = self.current_value(&def).await;
        let mut out = json!({
            "path": def.path,
            "value": value,
            "definition": def.definition_json(),
        });
        if let Some(origin) = self.origin_for(def.path) {
            out["origin"] = json!(origin);
        }
        Ok(out)
    }

    /// Completion must distinguish confirmed absence from a failed read. Public
    /// display getters keep their separate best-effort behavior.
    pub(crate) async fn completion_value(&self, path: &str) -> Result<Value> {
        let def = find_definition(path)
            .ok_or_else(|| Error::InvalidParams(format!("unknown setting: {path}")))?;
        let value = if def.sensitive {
            match self.secrets().load_fresh(def.path).await? {
                Some(_) => json!(REDACTED_PLACEHOLDER),
                None => Value::Null,
            }
        } else if let Some(registry) = self.registry_for(def.path) {
            wire_value(&def, registry.get(def.path).unwrap_or(Value::Null))
        } else {
            match self.store.get_setting(def.path).await? {
                Some(raw) => serde_json::from_str(&raw).map_err(|_| {
                    Error::Internal("stored setting cannot be projected for completion".into())
                })?,
                None => def.default_value.clone().unwrap_or(Value::Null),
            }
        };
        let mut out = json!({"path": def.path, "value": value});
        if let Some(origin) = self.origin_for(def.path) {
            out["origin"] = json!(origin);
        }
        Ok(out)
    }

    /// Capture ordinary server values while the revision gate is held. Hook
    /// compensation compares these again after secret rollback releases the
    /// gate, so it cannot undo a newer server-settings commit.
    pub(crate) async fn server_values(&self) -> Result<Map<String, Value>> {
        let mut values = Map::new();
        for def in definitions()
            .into_iter()
            .filter(|def| def.path.starts_with("server.") && !def.sensitive)
        {
            values.insert(
                def.path.to_string(),
                self.get(def.path).await?["value"].clone(),
            );
        }
        Ok(values)
    }

    /// Validate every setting and the registry's typed schema/pins before
    /// starting secret persistence. The commit revalidates after awaited I/O;
    /// placeholder presence is checked by `update_secrets` before any write.
    pub(crate) fn validate_update(
        &self,
        changes: &Value,
    ) -> Result<Vec<(SettingDefinition, Value)>> {
        let entries = changes
            .as_array()
            .ok_or_else(|| Error::InvalidParams("'changes' must be an array".to_string()))?;
        let mut planned: Vec<(SettingDefinition, Value)> = Vec::with_capacity(entries.len());
        for entry in entries {
            let path = entry
                .get("path")
                .and_then(|v| v.as_str())
                .ok_or_else(|| Error::InvalidParams("each change requires a 'path'".to_string()))?;
            // monorepo#1729 compatibility: pre-rename clients still write the
            // `backgroundAgents.*` paths. Tolerate-and-ignore these entries —
            // the renamed `quickActions.*` keys are the only writable surface.
            // Retired batching preferences are ignored: every ready entry batches.
            // The deprecated `providers.active` gets the same treatment so a
            // write can never recreate the key `migrate_active_provider_setting`
            // removed from config.toml (its catalog entry is read-only, but a
            // hard rejection would fail whole batches from old clients).
            if RETIRED_BACKGROUND_AGENT_PATHS.contains(&path)
                || path == DEPRECATED_ACTIVE_PROVIDER_PATH
                || DEPRECATED_QUICK_ACTION_SHARED_PATHS.contains(&path)
                || path == DEPRECATED_AUTO_RETIRE_PATH
                || path == "agents.flushQueuedMessages"
                || path == RETIRED_COW_ISOLATION_PATH
            {
                tracing::debug!(path, "ignoring settings.update for retired setting");
                continue;
            }
            let value = entry.get("value").cloned().ok_or_else(|| {
                Error::InvalidParams(format!("change for {path} requires a 'value'"))
            })?;
            let def = find_definition(path)
                .ok_or_else(|| Error::InvalidParams(format!("unknown setting: {path}")))?;
            if def.read_only {
                return Err(Error::InvalidParams(format!("{path} is read-only")));
            }
            def.validate(&value)?;
            let value = if path == "sharing.machineName" {
                let name = value.as_str().expect("string validated above");
                json!(
                    intent_core::settings_file::SharingSettings::normalize_machine_name(name)
                        .map_err(|error| Error::InvalidParams(error.to_string()))?
                )
            } else {
                value
            };
            validate_bare_model_id(path, &value)?;
            planned.push((def, value));
        }

        if let Some(reg) = self.registry {
            let changes = planned
                .iter()
                .filter(|(def, _)| KNOWN_PATHS.contains(&def.path))
                .map(|(def, value)| (def.path.to_string(), registry_value(def, value)))
                .collect::<Vec<_>>();
            reg.validate(&changes)?;
        }
        Ok(planned)
    }

    /// Persist only credentials, with their per-setting write guards held by
    /// the caller. No ordinary setting is changed until the final commit.
    pub(crate) async fn update_secrets(&self, changes: &Value) -> Result<SecretSettingsUpdate> {
        let planned = self.validate_update(changes)?;
        let mut update = SecretSettingsUpdate {
            repository_write: self.repository_write.clone(),
            ..Default::default()
        };
        let mut prior = Vec::new();
        for (def, _) in planned.iter().filter(|(def, _)| def.sensitive) {
            for path in std::iter::once(def.path)
                .chain(forge_token_secret_siblings(def.path).iter().copied())
            {
                if !prior.iter().any(|(p, _)| p == path) {
                    prior.push((path.to_string(), self.secrets().load_fresh(path).await?));
                }
            }
        }
        // Validate every placeholder before the first write, including when
        // it appears after another secret in a mixed batch.
        for (def, value) in &planned {
            if def.sensitive
                && value.as_str() == Some(REDACTED_PLACEHOLDER)
                && prior.iter().any(|(p, v)| p == def.path && v.is_none())
            {
                return Err(Error::InvalidParams(format!(
                    "{}: the redaction placeholder cannot be stored as a secret (no secret is currently stored for this setting)", def.path
                )));
            }
        }
        for (index, (def, value)) in planned
            .into_iter()
            .enumerate()
            .filter(|(_, (def, _))| def.sensitive)
        {
            if value.as_str() != Some(REDACTED_PLACEHOLDER) {
                let github_snapshot = async {
                    let guard = if def.path == crate::github_auth_ops::SECRET_ACCOUNT {
                        let guard = self.secrets().github_mutation().await?;
                        if update.github_generation != Some(*guard) {
                            // Preflight can precede another account's slow write.
                            // Snapshot the owner we will replace, not an earlier
                            // revoked/replaced credential from batch admission.
                            for (path, value) in prior
                                .iter_mut()
                                .filter(|(path, _)| is_github_credential(path))
                            {
                                *value = self.secrets().load_fresh(path).await?;
                            }
                            update.prior.retain(|(path, _)| !is_github_credential(path));
                            update
                                .written
                                .retain(|(path, _)| !is_github_credential(path));
                            update.github_generation = None;
                        }
                        Some(guard)
                    } else {
                        None
                    };
                    Ok::<_, Error>(guard)
                }
                .await;
                let mut github_guard = match github_snapshot {
                    Ok(guard) => guard,
                    Err(error) => return Err(update.compensate_error(self.secrets(), error).await),
                };
                let desired = match &value {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                let unchanged = prior
                    .iter()
                    .any(|(p, v)| p == def.path && v.as_deref() == Some(&desired))
                    && forge_token_secret_siblings(def.path)
                        .iter()
                        .all(|sibling| prior.iter().any(|(p, v)| p == sibling && v.is_none()))
                    && ForgeCredentialGroup::for_account(def.path)
                        .is_none_or(|group| !self.secrets().is_forge_quarantined(group));
                if unchanged {
                    continue;
                }
                if let Some(guard) = &mut github_guard {
                    **guard += 1;
                    update.github_generation = Some(**guard);
                }
                let siblings = forge_token_secret_siblings(def.path);
                let owns_account = |path: &str| path == def.path || siblings.contains(&path);
                if let Err(error) = self
                    .store_secret_and_clear_siblings(def.path, &desired)
                    .await
                {
                    // A repeated path may already have a completed write in
                    // this batch. Restore its original state only if the later
                    // failed mutation (including siblings) has settled.
                    if update.prior.iter().any(|(path, _)| owns_account(path)) {
                        let mut settled = true;
                        for path in std::iter::once(def.path).chain(siblings.iter().copied()) {
                            if self.secrets().settle_detached(path).await.is_err() {
                                update.prior.retain(|(path, _)| !owns_account(path));
                                update.written.retain(|(path, _)| !owns_account(path));
                                settled = false;
                                break;
                            }
                        }
                        // The failed write may have landed, and its own
                        // compensation may have failed: it is this batch's
                        // value too.
                        if settled {
                            update.record_written(def.path, &desired);
                        }
                    }
                    // Per-account guards remain held by the caller, without
                    // the revision gate. Never compensate untouched accounts
                    // or a failing operation whose state is still unknown.
                    drop(github_guard.take());
                    return Err(update.compensate_error(self.secrets(), error).await);
                }
                for (path, value) in prior.iter().filter(|(path, _)| owns_account(path)) {
                    if !update.prior.iter().any(|(p, _)| p == path) {
                        update.prior.push((path.clone(), value.clone()));
                    }
                }
                update.record_written(def.path, &desired);
            }
            update.applied.push((
                index,
                json!({ "path": def.path, "value": REDACTED_PLACEHOLDER }),
            ));
        }
        Ok(update)
    }

    /// Called with the revision gate held after secret persistence succeeds.
    /// Re-check ordinary values here: another settings call or a config-file
    /// reload may have committed while the secret store was busy.
    #[cfg(test)]
    pub(crate) async fn update_non_secrets(&self, changes: &Value) -> Result<Vec<(usize, Value)>> {
        self.update_non_secrets_with_outcome(changes)
            .await
            .map_err(NonSecretSettingsFailure::into_error)
    }

    pub(crate) async fn update_non_secrets_with_outcome(
        &self,
        changes: &Value,
    ) -> std::result::Result<Vec<(usize, Value)>, NonSecretSettingsFailure> {
        let mut ordinary_effect = false;
        self.update_non_secrets_inner(changes, &mut ordinary_effect)
            .await
            .map_err(|error| {
                if ordinary_effect {
                    NonSecretSettingsFailure::Indeterminate(error)
                } else {
                    NonSecretSettingsFailure::NoEffect(error)
                }
            })
    }

    async fn update_non_secrets_inner(
        &self,
        changes: &Value,
        ordinary_effect: &mut bool,
    ) -> Result<Vec<(usize, Value)>> {
        let planned = self.validate_update(changes)?;
        // Keep validated entries only when persisting them would change the
        // observable setting state. For TOML-backed keys, origin is part of
        // that state: writing an effective default while the key is absent is
        // a real default -> file transition, while rewriting the same file
        // value is a no-op. Flag-pinned entries remain in the plan so the
        // registry preserves its read-only rejection semantics.
        let mut mutations = Vec::with_capacity(planned.len());
        for (index, (def, value)) in planned
            .into_iter()
            .enumerate()
            .filter(|(_, (def, _))| !def.sensitive)
        {
            let unchanged = if let Some(reg) = self.registry_for(def.path) {
                match reg.origin(def.path) {
                    Some(SettingOrigin::File) => reg
                        .get(def.path)
                        .is_some_and(|current| current == registry_value(&def, &value)),
                    Some(SettingOrigin::Flag | SettingOrigin::Default) | None => false,
                }
            } else {
                match self.store.get_setting(def.path).await? {
                    Some(raw) => serde_json::from_str::<Value>(&raw).ok().as_ref() == Some(&value),
                    None => def.default_value.clone().unwrap_or(Value::Null) == value,
                }
            };
            if !unchanged {
                mutations.push((index, def, value));
            }
        }
        let planned = mutations;

        // Commit the TOML-backed subset as one atomic registry batch after
        // secret persistence. Capture current ordinary priors under the
        // revision gate so a DB failure compensates only this commit.
        let mut registry_rollback: Vec<(String, Value)> = Vec::new();
        if let Some(reg) = self.registry {
            let registry_changes: Vec<(String, Value)> = planned
                .iter()
                .filter(|(_, def, _)| KNOWN_PATHS.contains(&def.path))
                .map(|(_, def, value)| (def.path.to_string(), registry_value(def, value)))
                .collect();
            if !registry_changes.is_empty() {
                registry_rollback = registry_changes
                    .iter()
                    .map(|(path, _)| {
                        // `origin == File` means the key was explicitly in the
                        // file; otherwise roll back by removing it (Null).
                        let prior = match reg.origin(path) {
                            Some(SettingOrigin::File) => reg.get(path).unwrap_or(Value::Null),
                            _ => Value::Null,
                        };
                        (path.clone(), prior)
                    })
                    .collect();
                reg.apply_with_repository_write(
                    &registry_changes,
                    self.repository_write.as_deref(),
                    None,
                )?;
                // The registry returns no error after its successful rename:
                // failed validation/write has no ordinary publication. A later
                // failure after this point needs separate compensation evidence.
                *ordinary_effect = true;
            }
        }

        let mut applied = Vec::with_capacity(planned.len());
        for (index, def, value) in planned {
            let persisted = if self.registry_for(def.path).is_some() {
                // Already applied via the registry batch above. Normalize the
                // echoed value so number-typed settings keep the float wire
                // shape (`5181.0`) that `settings.get`/`settings.list` report.
                Ok(json!({ "path": def.path, "value": wire_value(&def, value) }))
            } else {
                match serde_json::to_string(&value) {
                    Ok(raw) => {
                        // Cancellation or an error cannot prove that an awaited
                        // database effect did not land. Existing best-effort
                        // registry rollback never upgrades that uncertainty.
                        *ordinary_effect = true;
                        self.store
                            .set_setting(def.path, &raw)
                            .await
                            .map(|()| json!({ "path": def.path, "value": value }))
                    }
                    Err(e) => Err(Error::Internal(format!("encode setting failed: {e}"))),
                }
            };
            match persisted {
                Ok(mut entry) => {
                    if let Some(origin) = self.origin_for(def.path) {
                        entry["origin"] = json!(origin);
                    }
                    applied.push((index, entry));
                }
                Err(e) => {
                    // Compensate the registry batch: without this, the TOML
                    // subset would stay applied on disk while the caller sees
                    // an error and never emits `settings:changed`.
                    if !registry_rollback.is_empty() {
                        if let Some(reg) = self.registry {
                            if let Err(rollback_err) = reg.apply_with_repository_write(
                                &registry_rollback,
                                self.repository_write.as_deref(),
                                None,
                            ) {
                                tracing::error!(
                                    error = %rollback_err,
                                    "settings.update registry rollback failed after \
                                     DB persistence error"
                                );
                            }
                        }
                    }
                    return Err(e);
                }
            }
        }
        Ok(applied)
    }

    #[cfg(test)]
    pub(crate) async fn update(&self, changes: &Value) -> Result<Vec<Value>> {
        let secrets = self.update_secrets(changes).await?;
        match self.update_non_secrets(changes).await {
            Ok(applied) => Ok(secrets.merge_applied(applied)),
            Err(error) => {
                secrets.rollback(self.secrets()).await;
                Err(error)
            }
        }
    }

    /// Persist `value` for the secret at `path`, then clear its
    /// [`forge_token_secret_siblings`]. A sibling delete can fail after the
    /// token already landed; the prior token and siblings are captured first
    /// and restored (best effort, failures logged) so the caller's error never
    /// leaves the new token persisted next to half-cleared grant metadata.
    /// A timed-out write or delete is still running on the blocking pool, so
    /// the restore waits for every such mutation on these accounts to settle
    /// first — otherwise a late completion would undo the restore. If one is
    /// still running past the settle cap the restore is skipped altogether and
    /// the unknown-state error surfaces: a blind restore could race the late
    /// completion, and the caller must reconcile the credential instead.
    async fn store_secret_and_clear_siblings(&self, path: &str, value: &str) -> Result<()> {
        let siblings = forge_token_secret_siblings(path);
        if siblings.is_empty() {
            return self.secrets().store(path, value).await;
        }
        let group = ForgeCredentialGroup::for_account(path);
        if let Some(group) = group {
            self.secrets().settle_forge_group(group).await?;
        }
        let was_quarantined = group.is_some_and(|g| self.secrets().is_forge_quarantined(g));
        let start_gen = group.map(|g| self.secrets().forge_quarantine_generation(g));
        let mut prior = Vec::with_capacity(siblings.len() + 1);
        for account in std::iter::once(path).chain(siblings.iter().copied()) {
            prior.push((account, self.secrets().load_fresh(account).await?));
        }
        let failure = match self.secrets().store(path, value).await {
            Ok(()) => match self.clear_forge_token_secret_siblings(path).await {
                Ok(()) => {
                    if let (Some(group), Some(gen)) = (group, start_gen) {
                        self.secrets()
                            .clear_forge_quarantine_if_generation(group, gen);
                    }
                    return Ok(());
                }
                Err(e) => e,
            },
            // A synchronous store error mutated nothing; a timed-out write may
            // still land, so wait for it and then put the prior value back.
            Err(e) => {
                if !self.secrets().settle_detached(path).await? {
                    return Err(e);
                }
                e
            }
        };
        for (account, _) in &prior {
            if let Err(settle_err) = self.secrets().settle_detached(account).await {
                tracing::warn!(
                    account = %account,
                    error = %failure,
                    "settings.update secret rollback skipped after forge token write error: a timed-out mutation is still running"
                );
                return Err(settle_err);
            }
        }
        let gen_after_settle = group.map(|g| self.secrets().forge_quarantine_generation(g));
        // Put the token and its siblings back only while the token is still
        // the one stored above: a newer token (another process's included)
        // stands, with its own siblings.
        let restore = prior
            .into_iter()
            .map(|(account, value)| (account.to_string(), value))
            .collect();
        match self
            .secrets()
            .restore_if_unchanged(path, vec![value.to_owned()], restore)
            .await
        {
            Ok(restored) => {
                if !restored {
                    tracing::info!(
                        account = %path,
                        "settings.update secret rollback skipped after forge token write error: a newer write replaced this one"
                    );
                }
                if !was_quarantined {
                    if let (Some(group), Some(gen)) = (group, gen_after_settle) {
                        self.secrets()
                            .clear_forge_quarantine_if_generation(group, gen);
                    }
                }
                Err(failure)
            }
            Err(restore_err) => {
                if let Some(group) = group {
                    self.secrets().quarantine_forge_credential(
                        group,
                        format!(
                            "settings.update secret rollback failed after forge token write error ({failure}): {restore_err}"
                        ),
                    );
                }
                tracing::error!(
                    account = %path,
                    error = %restore_err,
                    "settings.update secret rollback failed after forge token write error"
                );
                Err(Error::Internal(format!(
                    "settings.update failed ({failure}), and secret rollback was incomplete (see logs)"
                )))
            }
        }
    }

    /// Delete the [`forge_token_secret_siblings`] of `path` after its secret
    /// was stored or deleted through `settings.*` (a no-op for every other
    /// secret). Runs on the same [`AsyncSecretStore`] the token write went to,
    /// so the classifier that reads next sees token and siblings move together.
    async fn clear_forge_token_secret_siblings(&self, path: &str) -> Result<()> {
        for sibling in forge_token_secret_siblings(path) {
            self.secrets().delete(sibling).await?;
        }
        Ok(())
    }

    /// `settings.reset` → restore the default (remove the key from
    /// `config.toml` for TOML-backed keys / delete the persisted or secret
    /// value otherwise) and return the **redacted** `{ path, value, origin? }`;
    /// unknown path → `-32602`, flag-pinned key → `-32602`.
    #[cfg(test)]
    pub(crate) async fn reset(&self, path: &str) -> Result<Value> {
        self.reset_with_change(path).await.map(|(result, _)| result)
    }

    pub(crate) async fn reset_with_change(&self, path: &str) -> Result<(Value, bool)> {
        let def = find_definition(path)
            .ok_or_else(|| Error::InvalidParams(format!("unknown setting: {path}")))?;
        let changed = if def.sensitive {
            let _github_guard = if def.path == crate::github_auth_ops::SECRET_ACCOUNT {
                let mut guard = self.secrets().github_mutation().await?;
                *guard += 1;
                Some(guard)
            } else {
                None
            };
            let forge_group = ForgeCredentialGroup::for_account(def.path);
            if let Some(group) = forge_group {
                self.secrets().settle_forge_group(group).await?;
            }
            let was_quarantined =
                forge_group.is_some_and(|g| self.secrets().is_forge_quarantined(g));
            let start_gen = forge_group.map(|g| self.secrets().forge_quarantine_generation(g));
            // Siblings are cleared even when the token itself is absent: a
            // device grant's refresh token / expiry can outlive its access
            // token, and a reset must not leave that metadata orphaned.
            // Presence is read from the backing store, not the TTL cache: the
            // GitLab device flow stores behind the cache, and a cached
            // "absent" would skip the delete while the siblings still go.
            let mut changed = was_quarantined;
            for sibling in forge_token_secret_siblings(def.path) {
                if self.secrets().load_fresh(sibling).await?.is_some() {
                    changed = true;
                }
            }
            let deleted_token =
                if was_quarantined || self.secrets().load_fresh(def.path).await?.is_some() {
                    self.secrets().delete(def.path).await?;
                    changed = true;
                    true
                } else {
                    false
                };
            if let Err(err) = self.clear_forge_token_secret_siblings(def.path).await {
                if deleted_token {
                    if let Some(group) = forge_group {
                        self.secrets().quarantine_forge_credential(
                            group,
                            format!(
                                "settings.reset failed while clearing forge credential siblings for {}: {err}",
                                def.path
                            ),
                        );
                    }
                }
                return Err(err);
            }
            if let (Some(group), Some(gen)) = (forge_group, start_gen) {
                self.secrets()
                    .clear_forge_quarantine_if_generation(group, gen);
            }
            changed
        } else if let Some(reg) = self.registry_for(def.path) {
            if matches!(reg.origin(def.path), Some(SettingOrigin::Default)) {
                false
            } else {
                reg.apply_with_repository_write(
                    &[(def.path.to_string(), Value::Null)],
                    self.repository_write.as_deref(),
                    None,
                )?;
                true
            }
        } else if self.store.get_setting(def.path).await?.is_some() {
            self.store.delete_setting(def.path).await?;
            true
        } else {
            false
        };
        let value = self.current_value(&def).await;
        let mut result = json!({ "path": def.path, "value": value });
        if let Some(origin) = self.origin_for(def.path) {
            result["origin"] = json!(origin);
        }
        Ok((result, changed))
    }
}

/// Poll every future concurrently on the current task and collect their
/// results in input order. Small hand-rolled combinator that avoids pulling in
/// the `futures` crate solely for `join_all` on a bounded, short-lived vector.
async fn join_all_pinned<T>(
    mut futs: Vec<std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + '_>>>,
) -> Vec<T> {
    use std::task::Poll;
    let mut out: Vec<Option<T>> = (0..futs.len()).map(|_| None).collect();
    let mut remaining = futs.len();
    std::future::poll_fn(|cx| {
        for (i, slot) in out.iter_mut().enumerate() {
            if slot.is_none() {
                if let Poll::Ready(v) = futs[i].as_mut().poll(cx) {
                    *slot = Some(v);
                    remaining -= 1;
                }
            }
        }
        if remaining == 0 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    out.into_iter().map(|s| s.unwrap()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[intent_test_macros::daemon_test]
    async fn ordinary_outcome_attests_validation_and_atomic_file_no_effect() {
        let dir = crate::test_support::test_tempdir("ordinary-settings-no-effect");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let path = dir.path().join("config.toml");
        let registry = SettingsRegistry::load(&path).unwrap();
        let secrets = AsyncSecretStore::new(Arc::new(InMemorySecretStore::default()));
        let service = SettingsService::new(&store, &secrets, Some(&registry));
        let original = registry.snapshot();
        let error = service
            .update_non_secrets_with_outcome(&json!([
                {"path":"git.autoCommit","value":"invalid"}
            ]))
            .await
            .expect_err("validation must fail");
        assert!(error.no_effect());
        assert!(matches!(error.into_error(), Error::InvalidParams(_)));
        std::fs::rename(&path, dir.path().join("config.saved")).unwrap();
        std::fs::create_dir(&path).unwrap();
        let error = service
            .update_non_secrets_with_outcome(&json!([
                {"path":"git.autoCommit","value":false}
            ]))
            .await
            .expect_err("atomic file replacement must fail");
        assert!(error.no_effect());
        assert!(Arc::ptr_eq(&original, &registry.snapshot()));
        assert_eq!(store.get_setting("git.autoCommit").await.unwrap(), None);
    }

    #[intent_test_macros::daemon_test]
    async fn ordinary_outcome_never_attests_partial_database_writes_as_compensated() {
        let dir = crate::test_support::test_tempdir("ordinary-settings-partial-db");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = SettingsRegistry::load(dir.path().join("config.toml")).unwrap();
        sqlx::query("CREATE TRIGGER reject_workspace_rules BEFORE INSERT ON settings WHEN new.key = 'workspaceRules' BEGIN SELECT RAISE(FAIL, 'fixture refusal'); END")
            .execute(store.write_pool()).await.unwrap();
        let secrets = AsyncSecretStore::new(Arc::new(InMemorySecretStore::default()));
        let service = SettingsService::new(&store, &secrets, Some(&registry));
        let error = service
            .update_non_secrets_with_outcome(&json!([
                {"path":"git.autoCommit","value":false},
                {"path":"userRules","value":{"rule":"landed"}},
                {"path":"workspaceRules","value":{"rule":"refused"}}
            ]))
            .await
            .expect_err("the later database write must fail");
        assert!(!error.no_effect());
        assert!(matches!(error, NonSecretSettingsFailure::Indeterminate(_)));
        assert_eq!(registry.get("git.autoCommit"), Some(json!(true)));
        assert_eq!(
            store.get_setting("userRules").await.unwrap().as_deref(),
            Some("{\"rule\":\"landed\"}")
        );
        assert_eq!(store.get_setting("workspaceRules").await.unwrap(), None);
    }

    #[intent_test_macros::daemon_test]
    async fn ordinary_outcome_preserves_failed_registry_compensation_as_unknown() {
        let dir = crate::test_support::test_tempdir("ordinary-settings-rollback-failed");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let path = dir.path().join("config.toml");
        let registry = Arc::new(SettingsRegistry::load(&path).unwrap());
        sqlx::query("CREATE TRIGGER reject_workspace_rules BEFORE INSERT ON settings WHEN new.key = 'workspaceRules' BEGIN SELECT RAISE(FAIL, 'fixture refusal'); END")
            .execute(store.write_pool()).await.unwrap();
        let secrets = Arc::new(AsyncSecretStore::new(Arc::new(
            InMemorySecretStore::default(),
        )));
        let mut notice = registry.subscribe();
        let held = store.write_pool().acquire().await.unwrap();
        let task = tokio::spawn({
            let store = store.clone();
            let registry = registry.clone();
            async move {
                SettingsService::new(&store, &secrets, Some(&registry))
                    .update_non_secrets_with_outcome(&json!([
                        {"path":"git.autoCommit","value":false},
                        {"path":"workspaceRules","value":{"rule":"refused"}}
                    ]))
                    .await
            }
        });
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            notice.changed(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(registry.get("git.autoCommit"), Some(json!(false)));
        std::fs::rename(&path, dir.path().join("config.saved")).unwrap();
        std::fs::create_dir(&path).unwrap();
        drop(held);
        let error = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            task,
        )
        .await
        .unwrap()
        .unwrap()
        .expect_err("database refusal must trigger failing registry compensation");
        assert!(!error.no_effect());
        assert_eq!(registry.get("git.autoCommit"), Some(json!(false)));
        assert!(path.is_dir());
    }

    #[intent_test_macros::daemon_test]
    async fn provider_default_blanks_keep_write_responses_and_noops_consistent() {
        use crate::events::SubscriptionFilter;
        use intent_core::WorkspaceApi;

        let dir = crate::test_support::test_tempdir("settings-provider-default-blanks");
        let store = Store::open(&dir.path().join("settings.db")).await.unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "").unwrap();
        let registry = Arc::new(SettingsRegistry::load(&path).unwrap());
        let bus = crate::EventBus::new(store.clone());
        let services = crate::Services::new_isolated(store)
            .with_settings_registry(registry.clone())
            .with_event_bus(bus.clone());
        let mut events = bus.subscribe(SubscriptionFilter {
            event_types: vec![intent_core::events::SETTINGS_CHANGED.to_string()],
            ..Default::default()
        });
        let changes = json!([{"path": "model.providerDefaults", "value": {"codex": ""}}]);
        let applied = services.settings_update(changes.clone()).await.unwrap();
        let got = services
            .settings_get("model.providerDefaults".into())
            .await
            .unwrap();
        assert_eq!(applied["applied"][0]["value"], got["value"]);
        assert_eq!(applied["applied"][0]["origin"], got["origin"]);
        assert_eq!(got["origin"], json!("file"));
        assert_eq!(applied["revision"], got["revision"]);
        let first_event = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            events.recv(),
        )
        .await
        .expect("initial write event")
        .unwrap();
        assert_eq!(first_event[0].data["changes"], applied["applied"]);
        assert_eq!(first_event[0].data["revision"], got["revision"]);

        let generation = registry.generation();
        let text = std::fs::read_to_string(&path).unwrap();
        let repeated = services.settings_update(changes).await.unwrap();
        assert_eq!(repeated["applied"], json!([]));
        assert_eq!(repeated["revision"], applied["revision"]);
        assert_eq!(registry.generation(), generation);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        assert_eq!(
            services
                .settings_get("model.providerDefaults".into())
                .await
                .unwrap(),
            got
        );
        SettingsRegistry::load(&path).expect("accepted blank entries remain startup-compatible");

        // A subsequent real mutation is the event-ordering barrier: the
        // repeated request must not have emitted a settings:changed event.
        let next = services
            .settings_update(json!([{"path": "git.autoCommit", "value": false}]))
            .await
            .unwrap();
        let next_event = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            events.recv(),
        )
        .await
        .expect("next real mutation event")
        .unwrap();
        assert_eq!(next_event[0].data["changes"], next["applied"]);
        assert_eq!(next_event[0].data["revision"], next["revision"]);
    }

    #[intent_test_macros::daemon_test]
    async fn config_write_failure_preserves_update_and_reset_state_and_events() {
        use crate::events::SubscriptionFilter;
        use intent_core::WorkspaceApi;

        for reset in [false, true] {
            let dir = crate::test_support::test_tempdir("settings-write-failure");
            let store = Store::open(&dir.path().join("settings.db")).await.unwrap();
            let path = dir.path().join("config.toml");
            let seed = "# keep me\n[git]\nautoCommit = false\n";
            std::fs::write(&path, seed).unwrap();
            let registry = Arc::new(SettingsRegistry::load(&path).unwrap());
            let bus = crate::EventBus::new(store.clone());
            let services = crate::Services::new_isolated(store)
                .with_settings_registry(registry.clone())
                .with_event_bus(bus.clone());
            let mut events = bus.subscribe(SubscriptionFilter {
                event_types: vec![intent_core::events::SETTINGS_CHANGED.to_string()],
                ..Default::default()
            });
            let before = services
                .settings_get("git.autoCommit".into())
                .await
                .unwrap();
            let registry_events = registry.subscribe();
            let saved = dir.path().join("saved.toml");
            std::fs::rename(&path, &saved).unwrap();
            std::fs::create_dir(&path).unwrap();

            let result = if reset {
                services.settings_reset("git.autoCommit".into()).await
            } else {
                services
                    .settings_update(json!([
                        {"path": "git.autoCommit", "value": true},
                        {"path": "model.default", "value": "rejected-model"}
                    ]))
                    .await
            };
            assert!(matches!(result, Err(Error::Internal(_))), "{result:?}");
            std::fs::remove_dir(&path).unwrap();
            std::fs::rename(&saved, &path).unwrap();
            assert_eq!(std::fs::read_to_string(&path).unwrap(), seed);
            assert_eq!(
                services
                    .settings_get("git.autoCommit".into())
                    .await
                    .unwrap(),
                before,
                "failed update/reset must preserve value, origin, and revision"
            );
            assert_eq!(registry.generation(), 0);
            assert!(!registry_events.has_changed().unwrap());

            // The next successful update is also an event-ordering barrier:
            // no settings:changed notification from the failed write may
            // precede it, and its revision must only advance once.
            let applied = services
                .settings_update(json!([{"path": "rtk.enabled", "value": true}]))
                .await
                .unwrap();
            assert_eq!(applied["revision"], json!(1));
            let event = tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                events.recv(),
            )
            .await
            .expect("successful update event")
            .unwrap();
            assert_eq!(event.len(), 1);
            assert_eq!(event[0].data["revision"], applied["revision"]);
            assert_eq!(event[0].data["changes"], applied["applied"]);
            let fresh = SettingsRegistry::load(&path).unwrap();
            assert_eq!(fresh.get("git.autoCommit"), Some(json!(false)));
            assert_eq!(fresh.origin("git.autoCommit"), Some(SettingOrigin::File));
            assert_eq!(fresh.get("model.default"), Some(Value::Null));
            assert_eq!(fresh.origin("model.default"), Some(SettingOrigin::Default));
        }
    }

    #[tokio::test]
    async fn rejected_settings_batches_preserve_all_stores() {
        for (invalid_path, invalid_value) in [
            ("future.setting", json!(true)),
            ("agents.resumeInterruptedOnStart", json!("future-policy")),
            (
                "quickActions.providerSettings",
                json!({"future-provider": {"option": null}}),
            ),
        ] {
            let dir = crate::test_support::test_tempdir("settings-validation");
            let store = Store::open(&dir.path().join("settings.db")).await.unwrap();
            let path = dir.path().join("config.toml");
            let seed = "# keep me\n[git]\nautoCommit = true\n";
            std::fs::write(&path, seed).unwrap();
            let registry = SettingsRegistry::load(&path).unwrap();
            let raw_secrets = Arc::new(InMemorySecretStore::default());
            let secrets = AsyncSecretStore::new(raw_secrets.clone());
            let svc = SettingsService::new(&store, &secrets, Some(&registry));
            let before = svc.get("git.autoCommit").await.unwrap();
            let rx = registry.subscribe();
            let err = svc
                .update(&json!([
                    {"path": "git.autoCommit", "value": false},
                    {"path": "linear.token", "value": "must-not-be-stored"},
                    {"path": invalid_path, "value": invalid_value}
                ]))
                .await
                .unwrap_err();
            assert!(matches!(err, Error::InvalidParams(_)), "{err}");
            assert!(err.to_string().contains(invalid_path), "{err}");
            assert_eq!(svc.get("git.autoCommit").await.unwrap(), before);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), seed);
            assert_eq!(raw_secrets.load("linear.token").unwrap(), None);
            assert_eq!(store.get_setting("git.autoCommit").await.unwrap(), None);
            assert_eq!(registry.generation(), 0);
            assert!(!rx.has_changed().unwrap());
        }
    }

    /// `linear.token` must be a sensitive catalog entry so `settings.update`
    /// persists it to the shared secrets store under account `linear.token`
    /// (account = setting path) — the exact entry `intent-linear`'s token
    /// resolver reads.
    #[test]
    fn linear_token_is_a_sensitive_catalog_entry() {
        let def = find_definition("linear.token").expect("linear.token missing from catalog");
        assert_eq!(
            def.path, "linear.token",
            "secrets-store account = setting path"
        );
        assert!(
            def.sensitive,
            "must persist to the secret store + redact on the wire"
        );
        assert!(!def.read_only);
        assert_eq!(def.category, "linear");
        assert!(matches!(def.ty, SettingType::String));
        assert!(def.default_value.is_none());
    }

    /// Every setting an Assistant chat card may change, pinned so that adding
    /// a daemon setting is a reviewed decision: a new non-sensitive setting is
    /// proposable by default and lands in this list, unless it belongs in
    /// `PROPOSAL_EXCLUDED_PREFIXES` / `PROPOSAL_EXCLUDED_PATHS` because it
    /// controls access, credentials, executables, locations or opaque state.
    /// Clients apply any proposable path through `settings.update`, so this
    /// list is also the set chat cards must be able to apply.
    #[test]
    fn proposable_settings_are_pinned() {
        let expected: &[&str] = &[
            "providers.enabled",
            "providers.order",
            "providers.fastMode",
            "model.default",
            "model.defaultProvider",
            "model.providerDefaults",
            "model.defaultReasoningEffort",
            "quickActions.typeOverrides",
            "quickActions.typeReasoningEffortOverrides",
            "specialists.default",
            "workspace.branchPrefix",
            "git.autoCommit",
            "workspace.autoArchiveIdleAfterDays",
            "workspace.purgeArchivedAfterDays",
            "workspace.repoCacheRefreshHours",
            "mcp.enableUserServers",
            "mcp.disabledServers",
            "notifications.enabled",
            "notifications.soundEnabled",
            "notifications.soundOnlyWhenUnfocused",
            "notifications.volume",
            "rtk.enabled",
            "voice.provider",
            "voice.language",
            "voice.openai.model",
            "voice.fal.model",
            "voice.whisper.model",
            "voice.workspaceVocabulary.maxTerms",
            "voice.vocabulary",
            "context.enabled",
            "context.allowIndexing",
            "storage.autoCleanupEnabled",
            "storage.lowSpaceThresholdGb",
            "storage.targetFreeSpaceGb",
            "storage.predictHorizonHours",
            "storage.idleArtifactAgeHours",
            "storage.autoCleanupIncludeArchivedWorkspaces",
            "logging.level",
            "agents.maxConcurrent",
            "agents.memoryBudgetMb",
            "agents.workloadMemoryMaxMb",
            "agents.acpNodeMaxOldSpaceMb",
            "agents.maxConcurrentAdapters",
            "agents.maxTopLevelAgents",
            "agents.maxSubAgents",
            "agents.maxDelegationDepth",
            "agents.idleReapMinutes",
            "agents.reportToParentDebounceSeconds",
            "agents.historyReplayToolContentChars",
            "agents.toolPayloadRetentionDays",
            "agents.resumeInterruptedOnStart",
            "agents.resumePromptEnabled",
            "agents.resumePromptThresholdTokens",
            "agents.autoCompactEnabled",
            "agents.autoCompactThresholdTokens",
            "agents.turnCompactEnabled",
            "agents.turnCompactClaudeThresholdTokens",
            "agents.turnCompactCodexThresholdTokens",
            "agents.imageRetentionTurns",
            "events.streamRetentionHours",
            "scripts.outputRetentionHours",
            "scripts.outputMaxBytesPerRun",
            "workspaceApi.maxOutputChars",
            "workspaceApi.toonOutput",
            "agentFeatures.backgroundHooks",
            "agentFeatures.hostExec",
            "agentFeatures.scripts",
            "agentFeatures.terminalAccess",
            "agentFeatures.browserAutomation",
            "agentFeatures.desktopControl",
            "agentFeatures.richChatBlocks",
            "agentFeatures.structuredQuestions",
            "agentFeatures.secretRequests",
            "agentFeatures.attentionRequests",
            "agentFeatures.stateSnapshot",
            "agentFeatures.prMonitor",
            "agentFeatures.taskGraph",
            "agentFeatures.peerAgents",
            "agentFeatures.mcpTools",
            "agentFeatures.crossWorkspaceSearch",
            "prMonitor.maxPerAgent",
            "prMonitor.debounceSeconds",
            "prMonitor.pollSeconds",
            "prMonitor.hourlyRequestBudget",
            "prMonitor.quotaSharePercent",
            "prCache.maxAgeSeconds",
            "updates.checkOnIdle",
            "updates.idleCheckIntervalMinutes",
            "updates.idleGraceSeconds",
        ];
        let actual: Vec<&str> = definitions()
            .iter()
            .filter(|def| def.proposable())
            .map(|def| def.path)
            .collect();
        assert_eq!(
            actual, expected,
            "classify the new or changed setting: add it to this list if a chat \
             card may change it, or to PROPOSAL_EXCLUDED_PATHS / \
             PROPOSAL_EXCLUDED_PREFIXES if it is security-relevant"
        );
    }

    /// Sensitive, read-only and excluded settings are never proposable, and
    /// the wire definition always carries the flag so a client can tell a
    /// refusal apart from an older daemon that omits it.
    #[test]
    fn proposable_flag_is_on_the_wire_and_excludes_security_relevant_settings() {
        for def in definitions() {
            let wire = def.definition_json();
            assert_eq!(
                wire.get("proposable"),
                Some(&json!(def.proposable())),
                "{} must always carry proposable",
                def.path
            );
            if def.sensitive || def.read_only {
                assert!(!def.proposable(), "{} must not be proposable", def.path);
            }
        }
        for path in [
            "server.port",
            "server.bindAddress",
            "server.auth.enabled",
            "server.auth.token",
            "server.originAllowList",
            "sharing.maxGuestConnections",
            "sourceControl.github.apiBaseUrl",
            "sourceControl.github.exposeGitCredentialToChildren",
            "accounts.sentry.organization",
            "identity.provider",
            "workspace.sshKeyPath",
            "workspace.defaultShell",
            "providers.paths",
            "context.auggiePath",
            "storage.dataDir",
            "permissions.rules",
            "userRules",
            "workspaceRules",
            "specialists.dir",
            "linear.token",
            "remoteAgents.permission",
            "remoteAgents.allowHomes",
            "remoteAgents.workDir",
            "remoteAgents.purgeIdleAfterDays",
            "daemon.mode",
            "voice.whisper.allowOnOrchestrator",
            "agents.permissionPolicy",
        ] {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert!(!def.proposable(), "{path} must not be proposable");
            assert_eq!(def.definition_json()["proposable"], json!(false), "{path}");
        }
        for path in [
            "agentFeatures.hostExec",
            "prMonitor.pollSeconds",
            "agents.maxConcurrent",
            "agents.memoryBudgetMb",
            "agents.workloadMemoryMaxMb",
            "workspace.purgeArchivedAfterDays",
        ] {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert_eq!(def.definition_json()["proposable"], json!(true), "{path}");
        }
    }

    /// `accounts.sentry.token` must be sensitive so `settings.update` persists
    /// it to the shared secrets store under account = setting path (never the
    /// DB) and every wire read (`settings.list` / `settings.get`) redacts it to
    /// a placeholder or `null` when unset.
    #[test]
    fn new_secret_catalog_entries_are_sensitive() {
        let path = "accounts.sentry.token";
        let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
        assert_eq!(def.path, path);
        assert!(def.sensitive, "{path} must be a sensitive catalog entry");
        assert!(!def.read_only, "{path} must not be read-only");
        assert!(matches!(def.ty, SettingType::String));
        assert!(def.default_value.is_none(), "{path} default is null");
    }

    /// `voice.vocabulary` is a non-secret string-array (Object) entry whose
    /// default is the minimal `["Intent"]` seed — users add their own terms.
    #[test]
    fn voice_vocabulary_is_a_string_array_with_the_default_terms() {
        let def = find_definition("voice.vocabulary").expect("voice.vocabulary missing");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "voice");
        assert!(matches!(def.ty, SettingType::Object));
        let default = def.default_value.expect("voice.vocabulary default");
        assert_eq!(default, json!(crate::voice_ops::DEFAULT_VOCABULARY));
        assert_eq!(default, json!(["Intent"]));
    }

    /// `workspace.sshKeyPath` is a **plain non-secret** path setting: the value
    /// is a filesystem path pointing at the key, not key material — the real
    /// secret is the key file on disk. Marking the catalog entry as sensitive
    /// makes `settings.get` return the redaction placeholder, which
    /// permanently breaks the FE `git`-env consumer (`app-settings.service.ts`
    /// `getSshKeyPath` must read the real path back to hand it to `git`).
    #[test]
    fn ssh_key_path_is_a_plain_non_secret_string() {
        let def = find_definition("workspace.sshKeyPath").expect("workspace.sshKeyPath missing");
        assert!(
            !def.sensitive,
            "workspace.sshKeyPath is a path setting, not key material"
        );
        assert!(!def.read_only);
        assert_eq!(def.category, "workspace");
        assert!(matches!(def.ty, SettingType::String));
        assert!(def.default_value.is_none());
    }

    /// The non-secret companion of `accounts.sentry.token` lives beside it in
    /// the `accounts` category with no default (the FE opts in per install).
    #[test]
    fn sentry_organization_is_a_plain_string_setting() {
        let def =
            find_definition("accounts.sentry.organization").expect("sentry organization missing");
        assert!(!def.sensitive);
        assert!(matches!(def.ty, SettingType::String));
        assert_eq!(def.category, "accounts");
        assert!(def.default_value.is_none());
    }

    /// The `ai.*` group is retired: no catalog entry may remain for any of its
    /// keys (the app drives AI via ACP agent providers, not a direct provider).
    #[test]
    fn ai_group_is_gone_from_the_catalog() {
        for path in [
            "ai.apiToken",
            "ai.apiUrl",
            "ai.model",
            "ai.temperature",
            "ai.maxTokens",
            "ai.streamingSpeed",
        ] {
            assert!(
                find_definition(path).is_none(),
                "{path} must not be in the catalog"
            );
        }
        assert!(definitions().iter().all(|d| d.category != "ai"));
    }

    /// `server.listenMode` is retired: the daemon always serves UDS and the
    /// TCP/WSS listener is governed by `server.wsApi.enabled`, so no catalog
    /// entry may remain for the old key.
    #[test]
    fn listen_mode_is_gone_from_the_catalog() {
        assert!(
            find_definition("server.listenMode").is_none(),
            "server.listenMode must not be in the catalog"
        );
    }

    #[test]
    fn connection_port_catalog_distinguishes_preserved_legacy_value() {
        let legacy = find_definition("server.port").unwrap();
        let live = find_definition("server.wsApi.port").unwrap();
        assert_eq!(legacy.label, "Legacy port (unused)");
        assert!(legacy.description.contains("server.wsApi.port"));
        assert_eq!(live.label, "Backend connection port");
        // Older clients can still read, update and reset their saved legacy key.
        assert!(!legacy.read_only);
        assert!(!live.read_only);
        legacy.validate(&json!(5182)).unwrap();
        live.validate(&json!(5182)).unwrap();
    }

    /// `model.workspaceOverrides` is retired (monorepo#1000): the per-workspace
    /// model override layer is gone, so no catalog entry may remain and
    /// `settings.list` never advertises the path.
    #[test]
    fn workspace_overrides_is_gone_from_the_catalog() {
        assert!(
            find_definition(RETIRED_WORKSPACE_OVERRIDES_PATH).is_none(),
            "model.workspaceOverrides must not be in the catalog"
        );
    }

    /// The non-secret gap entries live in the catalog as opaque `Object`
    /// settings with a documented default. Each is validated by shape only;
    /// downstream consumers own the internal schema (permission rules, prompt
    /// rules, known repos, change-history bags, workspace-initializer state,
    /// hardware-console state).
    #[test]
    fn non_secret_object_gap_entries_have_defaults() {
        for path in [
            "permissions.rules",
            "userRules",
            "workspaceRules",
            "repos.known",
            "workspace.changeHistory",
            "workspaceInitializer.state",
            "hardwareConsole.state",
            "providerSwitch.state",
            "setupScriptBanner.state",
        ] {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert!(!def.sensitive, "{path} must be non-secret");
            assert!(
                matches!(def.ty, SettingType::Object),
                "{path} must be Object"
            );
            assert!(def.default_value.is_some(), "{path} has a default");
        }
    }

    /// Ports the FE `notificationSettings` electron-store bag as four
    /// individually-addressable, non-secret catalog entries under the
    /// `notifications` category. `notifications.volume` carries a documented
    /// `0.0..=1.0` clamp so out-of-range writes surface as `-32602`.
    #[test]
    fn notifications_catalog_entries_match_fe_shape() {
        for (path, expect_bool, default) in [
            ("notifications.enabled", true, json!(true)),
            ("notifications.soundEnabled", true, json!(true)),
            ("notifications.soundOnlyWhenUnfocused", true, json!(true)),
            ("notifications.volume", false, json!(0.5)),
        ] {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert!(!def.sensitive, "{path} must be non-secret");
            assert!(!def.read_only, "{path} must not be read-only");
            assert_eq!(def.category, "notifications");
            assert_eq!(def.default_value.as_ref(), Some(&default));
            if expect_bool {
                assert!(
                    matches!(def.ty, SettingType::Boolean),
                    "{path} must be Boolean"
                );
            } else {
                assert!(
                    matches!(
                        def.ty,
                        SettingType::Number {
                            min: Some(0.0),
                            max: Some(1.0),
                        }
                    ),
                    "{path} must be a Number clamped to 0..=1"
                );
            }
        }
    }

    /// A [`SecretStore`] whose `load` blocks the calling thread for `hang_for`
    /// before returning `None` — models a locked / prompting OS keychain that
    /// used to hang `settings.list` indefinitely.
    #[derive(Debug)]
    /// A wedged keychain: every call blocks until the test opens the gate.
    /// An answer that arrives while the gate is still shut came from the
    /// wrapper's timeout, never from the store — proof with no clock. Hold
    /// [`GatedSecretStore::open_on_drop`] so the parked blocking-pool threads
    /// exit when the test ends.
    #[derive(Default)]
    struct GatedSecretStore {
        open: Mutex<bool>,
        opened: std::sync::Condvar,
    }
    impl GatedSecretStore {
        fn open(&self) {
            *self.open.lock().unwrap() = true;
            self.opened.notify_all();
        }
        /// Opens the gate when dropped — also on a failed assertion, whose
        /// runtime shutdown would otherwise wait on the parked threads.
        fn open_on_drop(self: &Arc<Self>) -> impl Drop {
            struct OpenOnDrop(Arc<GatedSecretStore>);
            impl Drop for OpenOnDrop {
                fn drop(&mut self) {
                    self.0.open();
                }
            }
            OpenOnDrop(Arc::clone(self))
        }
        fn wait(&self) {
            let open = self.open.lock().unwrap();
            drop(self.opened.wait_while(open, |open| !*open).unwrap());
        }
    }
    impl SecretStore for GatedSecretStore {
        fn load(&self, _account: &str) -> Result<Option<String>> {
            self.wait();
            Ok(None)
        }
        fn store(&self, _account: &str, _value: &str) -> Result<()> {
            self.wait();
            Ok(())
        }
        fn delete(&self, _account: &str) -> Result<()> {
            self.wait();
            Ok(())
        }
    }

    /// Regression: a stalled OS keychain (e.g. locked, prompting) MUST NOT hang
    /// `settings.list`. Each sensitive setting is bounded by
    /// [`SECRET_OP_TIMEOUT`] and, on timeout, reads as `null` (absent) so the
    /// response reaches the wire — never a silent drop over WS/UDS.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn settings_list_survives_a_hung_keychain() {
        let tmp =
            std::env::temp_dir().join(format!("intentd-settings-hang-{}.db", uuid::Uuid::new_v4()));
        let store = Store::open(&tmp).await.expect("open store");
        // Compressed load budget (`with_timings`) so the timeout path runs in
        // milliseconds instead of the production 3s default.
        let load_timeout = Duration::from_millis(100);
        // The keychain stays wedged until the list has answered, so a list
        // that waits on the store instead of its load budget hangs into the
        // guard below.
        let gated = Arc::new(GatedSecretStore::default());
        let _open = gated.open_on_drop();
        let secrets = AsyncSecretStore::with_timings(
            gated.clone(),
            load_timeout,
            DEFAULT_WRITE_TIMEOUT,
            DEFAULT_CACHE_TTL,
            DEFAULT_WARN_INTERVAL,
        );
        let svc = SettingsService::new(&store, &secrets, None);

        let list = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            svc.list(),
        )
        .await
        .expect("settings.list must not hang when the keychain stalls")
        .expect("settings.list must not return a domain error");

        // Every sensitive entry MUST redact to `null` (absent) — the timed-out
        // load is treated as "not present" so the response is well-formed.
        let arr = list["settings"].as_array().expect("settings array");
        let mut sensitive_seen = 0;
        for entry in arr {
            if entry["sensitive"] == json!(true) {
                sensitive_seen += 1;
                assert_eq!(
                    entry["value"],
                    Value::Null,
                    "hung keychain must read as absent for {}: {entry}",
                    entry["path"],
                );
            }
        }
        assert!(sensitive_seen > 0, "catalog must contain sensitive entries");

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// Regression: `settings.update` on a sensitive path with a stalled
    /// keychain MUST surface `Error::Internal` (→ `-32603`) instead of hanging
    /// the transport task — the write path is symmetric with the read path.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn settings_update_secret_times_out_on_hung_keychain() {
        let tmp = std::env::temp_dir().join(format!(
            "intentd-settings-hang-update-{}.db",
            uuid::Uuid::new_v4()
        ));
        let store = Store::open(&tmp).await.expect("open store");
        // Compressed write budget (`with_timings`) so the timeout path runs
        // in milliseconds instead of the production 10s default; the stall
        // stays well over the budget but short enough that the blocking-pool
        // shutdown at end-of-test doesn't hold up the whole test binary.
        let write_timeout = Duration::from_millis(150);
        // Wedged until the update has answered: only the write budget can end
        // it, and an update that waits on the store hangs into the guard.
        let gated = Arc::new(GatedSecretStore::default());
        let _open = gated.open_on_drop();
        let secrets = AsyncSecretStore::with_timings(
            gated.clone(),
            DEFAULT_LOAD_TIMEOUT,
            write_timeout,
            DEFAULT_CACHE_TTL,
            DEFAULT_WARN_INTERVAL,
        );
        let svc = SettingsService::new(&store, &secrets, None);

        let err = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            svc.update(&json!([{ "path": "linear.token", "value": "irrelevant" }])),
        )
        .await
        .expect("settings.update must not hang past the budget")
        .expect_err("hung keychain must surface an error, not success");
        assert!(
            matches!(err, Error::Internal(_)),
            "expected Error::Internal, got {err:?}",
        );

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// Regression (intent#4383): a client that round-trips `settings.list`
    /// back into `settings.update` echoes the redaction placeholder for every
    /// sensitive path it did not touch. The placeholder MUST NOT replace the
    /// stored secret; the entry is echoed (redacted) without a store write,
    /// and a literal value still replaces as before.
    #[tokio::test]
    async fn update_with_redaction_placeholder_keeps_stored_secret() {
        let tmp = std::env::temp_dir().join(format!(
            "intentd-settings-placeholder-keep-{}.db",
            uuid::Uuid::new_v4()
        ));
        let store = Store::open(&tmp).await.expect("open store");
        let raw_secrets = Arc::new(InMemorySecretStore::default());
        let secrets: Arc<dyn SecretStore> = raw_secrets.clone();
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, None);

        svc.update(&json!([{ "path": "linear.token", "value": "lin_original" }]))
            .await
            .expect("store the original secret");
        assert_eq!(
            raw_secrets.load("linear.token").expect("load"),
            Some("lin_original".to_string())
        );

        // Echoing the placeholder is a no-op for the secret; the applied
        // entry still carries the redacted value.
        let applied = svc
            .update(&json!([{ "path": "linear.token", "value": REDACTED_PLACEHOLDER }]))
            .await
            .expect("placeholder on a stored secret must be accepted");
        assert_eq!(
            applied,
            vec![json!({ "path": "linear.token", "value": REDACTED_PLACEHOLDER })]
        );
        assert_eq!(
            raw_secrets.load("linear.token").expect("load"),
            Some("lin_original".to_string()),
            "placeholder must not clobber the stored secret"
        );

        // A literal value still replaces the stored secret.
        svc.update(&json!([{ "path": "linear.token", "value": "lin_rotated" }]))
            .await
            .expect("literal replaces");
        assert_eq!(
            raw_secrets.load("linear.token").expect("load"),
            Some("lin_rotated".to_string())
        );

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// Regression (intentd#2036 review): a `sourceControl.gitlab.token`
    /// written through `settings.update` is a PAT. The device-grant siblings
    /// a previous `sourceControl.connect` stored (`refreshToken`,
    /// `tokenExpiresAt`) must go with it, so the credential classifies as
    /// [`StoredCredential::Pat`] and the auth-status probe never refreshes
    /// or disconnects over the user's PAT with the stale grant; `settings.reset`
    /// clears the siblings with the token.
    #[tokio::test]
    async fn gitlab_token_written_via_settings_clears_the_device_grant_siblings() {
        use intent_core::FileSecretStore;
        use intent_sourcecontrol::gitlab_auth::stored_credential;
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };
        use intent_sourcecontrol::StoredCredential;

        let dir = crate::test_support::test_tempdir("settings-gitlab-token-siblings");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let file_store = FileSecretStore::with_path(dir.path().join("secrets.json"));
        let secrets = AsyncSecretStore::new(Arc::new(file_store.clone()));
        let svc = SettingsService::new(&store, &secrets, None);

        // What a completed device grant leaves behind (near / past expiry).
        file_store.store(SECRET_ACCOUNT, "glo_device").unwrap();
        file_store
            .store(REFRESH_SECRET_ACCOUNT, "glr_device")
            .unwrap();
        file_store.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        assert!(matches!(
            stored_credential(file_store.clone()).await.unwrap(),
            StoredCredential::Device {
                expires_at: Some(1)
            }
        ));

        svc.update(&json!([{ "path": SECRET_ACCOUNT, "value": "glpat-pasted" }]))
            .await
            .expect("store the pat");
        assert_eq!(
            file_store.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glpat-pasted")
        );
        assert_eq!(file_store.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(file_store.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(
            stored_credential(file_store.clone()).await.unwrap(),
            StoredCredential::Pat,
            "a token written through settings is a PAT: never refreshed"
        );

        // Reset takes any siblings with the token too.
        file_store
            .store(REFRESH_SECRET_ACCOUNT, "glr_stale")
            .unwrap();
        file_store.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        let (_, changed) = svc.reset_with_change(SECRET_ACCOUNT).await.expect("reset");
        assert!(changed);
        assert_eq!(file_store.load(SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(file_store.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(file_store.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(
            stored_credential(file_store).await.unwrap(),
            StoredCredential::None
        );
    }

    /// Regression (intentd#2042 review): `settings.reset` of
    /// `sourceControl.gitlab.token` clears the device-grant siblings even
    /// when the access token itself is already gone, so no orphan
    /// `refreshToken` / `tokenExpiresAt` survives; the reset counts as a
    /// change when only siblings existed, and as a no-op when nothing did.
    #[tokio::test]
    async fn gitlab_token_reset_clears_orphan_device_grant_siblings() {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };

        let dir = crate::test_support::test_tempdir("settings-gitlab-reset-orphans");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let raw_secrets = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(raw_secrets.clone());
        let svc = SettingsService::new(&store, &secrets, None);

        raw_secrets
            .store(REFRESH_SECRET_ACCOUNT, "glr_orphan")
            .unwrap();
        raw_secrets.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        assert_eq!(raw_secrets.load(SECRET_ACCOUNT).unwrap(), None);

        let (_, changed) = svc.reset_with_change(SECRET_ACCOUNT).await.expect("reset");
        assert!(changed, "clearing orphan siblings is a change");
        assert_eq!(
            raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap(),
            None,
            "reset left orphan refresh metadata"
        );
        assert_eq!(
            raw_secrets.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(),
            None,
            "reset left orphan expiry metadata"
        );

        let (_, changed) = svc.reset_with_change(SECRET_ACCOUNT).await.expect("reset");
        assert!(!changed, "nothing left to clear");
    }

    /// Regression (intentd#2042 review): an explicit `settings.update` that
    /// repeats the stored forge token is still a PAT write — the device-grant
    /// siblings must go even though the token itself is unchanged, so retrying
    /// the same paste never leaves the credential classified as a device
    /// grant. A repeated write of a secret without siblings stays a no-op.
    #[tokio::test]
    async fn forge_token_rewritten_with_the_same_value_still_clears_the_siblings() {
        use crate::github_auth_ops::SECRET_ACCOUNT as GITHUB_ACCOUNT;
        use crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT;
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };

        let dir = crate::test_support::test_tempdir("settings-forge-token-same-value");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let raw_secrets = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(raw_secrets.clone());
        let svc = SettingsService::new(&store, &secrets, None);

        raw_secrets.store(SECRET_ACCOUNT, "glo_same").unwrap();
        raw_secrets
            .store(REFRESH_SECRET_ACCOUNT, "glr_device")
            .unwrap();
        raw_secrets.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        let applied = svc
            .update(&json!([{ "path": SECRET_ACCOUNT, "value": "glo_same" }]))
            .await
            .expect("rewrite the same token");
        assert_eq!(
            applied,
            vec![json!({ "path": SECRET_ACCOUNT, "value": REDACTED_PLACEHOLDER })],
            "a same-value write with siblings present is a change"
        );
        assert_eq!(
            raw_secrets.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glo_same")
        );
        assert_eq!(raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(raw_secrets.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);

        raw_secrets.store(GITHUB_ACCOUNT, "gho_same").unwrap();
        raw_secrets
            .store(GITHUB_TOKEN_METHOD_ACCOUNT, "device")
            .unwrap();
        svc.update(&json!([{ "path": GITHUB_ACCOUNT, "value": "gho_same" }]))
            .await
            .expect("rewrite the same token");
        assert_eq!(
            raw_secrets.load(GITHUB_ACCOUNT).unwrap().as_deref(),
            Some("gho_same")
        );
        assert_eq!(raw_secrets.load(GITHUB_TOKEN_METHOD_ACCOUNT).unwrap(), None);

        // With the siblings gone (or for a secret that has none) the same
        // value is still filtered as unchanged.
        let applied = svc
            .update(&json!([{ "path": SECRET_ACCOUNT, "value": "glo_same" }]))
            .await
            .expect("rewrite again");
        assert!(
            applied.is_empty(),
            "no siblings left: same value is a no-op"
        );
        raw_secrets.store("linear.token", "lin_same").unwrap();
        let applied = svc
            .update(&json!([{ "path": "linear.token", "value": "lin_same" }]))
            .await
            .expect("rewrite a sibling-less secret");
        assert!(applied.is_empty(), "sibling-less same value is a no-op");
    }

    /// Regression (intentd#2042 review): the GitLab device flow writes the
    /// token through its own `FileSecretStore` handle, behind the
    /// [`AsyncSecretStore`] TTL cache. A `settings.reset` (or a same-value
    /// `settings.update`) that decided on the cached "absent" would skip the
    /// delete and leave the token reclassified as a PAT — write paths must
    /// consult the backing store, not the cache.
    #[tokio::test]
    async fn gitlab_token_reset_deletes_a_token_written_behind_the_cache() {
        use intent_core::FileSecretStore;
        use intent_sourcecontrol::gitlab_auth::stored_credential;
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };
        use intent_sourcecontrol::StoredCredential;

        let dir = crate::test_support::test_tempdir("settings-gitlab-token-behind-cache");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let file_store = FileSecretStore::with_path(dir.path().join("secrets.json"));
        let secrets = AsyncSecretStore::new(Arc::new(file_store.clone()));
        let svc = SettingsService::new(&store, &secrets, None);

        // `settings.list` caches the token (and only the token) as absent.
        svc.list().await.expect("list");
        assert_eq!(secrets.load(SECRET_ACCOUNT).await.unwrap(), None);

        // A device grant completes through the sibling `FileSecretStore`
        // handle — the cache never hears about it.
        file_store.store(SECRET_ACCOUNT, "glo_device").unwrap();
        file_store
            .store(REFRESH_SECRET_ACCOUNT, "glr_device")
            .unwrap();
        file_store.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        assert_eq!(
            secrets.load(SECRET_ACCOUNT).await.unwrap(),
            None,
            "precondition: the cache still serves the stale absence"
        );

        let (_, changed) = svc.reset_with_change(SECRET_ACCOUNT).await.expect("reset");
        assert!(changed, "the reset deleted a stored credential");
        assert_eq!(file_store.load(SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(file_store.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(file_store.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(
            stored_credential(file_store.clone()).await.unwrap(),
            StoredCredential::None,
            "reset must not leave the access token behind as a PAT"
        );

        // A stale cached *presence* must not skip a write either: the cache
        // remembers the PAT written through settings, a device grant then
        // replaces it behind the cache, and the user pastes the PAT again.
        svc.update(&json!([{ "path": SECRET_ACCOUNT, "value": "glpat-pasted" }]))
            .await
            .expect("pat write");
        file_store.store(SECRET_ACCOUNT, "glo_device").unwrap();
        file_store
            .store(REFRESH_SECRET_ACCOUNT, "glr_device")
            .unwrap();
        file_store.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        assert_eq!(
            secrets.load(SECRET_ACCOUNT).await.unwrap().as_deref(),
            Some("glpat-pasted"),
            "precondition: the cache still serves the stale PAT"
        );
        let applied = svc
            .update(&json!([{ "path": SECRET_ACCOUNT, "value": "glpat-pasted" }]))
            .await
            .expect("pat write again");
        assert_eq!(applied.len(), 1, "the write must reach the store");
        assert_eq!(
            file_store.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glpat-pasted")
        );
        assert_eq!(
            stored_credential(file_store).await.unwrap(),
            StoredCredential::Pat,
            "the device grant behind the cache must be replaced by the PAT"
        );
    }

    /// An [`InMemorySecretStore`] whose `delete` fails for one account —
    /// models a backing-store error midway through the sibling clear.
    #[derive(Debug)]
    struct FailingDeleteSecretStore {
        inner: InMemorySecretStore,
        fail_delete_for: &'static str,
    }
    impl SecretStore for FailingDeleteSecretStore {
        fn load(&self, account: &str) -> Result<Option<String>> {
            self.inner.load(account)
        }
        fn store(&self, account: &str, value: &str) -> Result<()> {
            self.inner.store(account, value)
        }
        fn delete(&self, account: &str) -> Result<()> {
            if account == self.fail_delete_for {
                return Err(Error::Internal(format!(
                    "injected delete failure for {account}"
                )));
            }
            self.inner.delete(account)
        }
    }

    /// Regression (intentd#2042 review): when the sibling clear fails after
    /// the new token landed, `settings.update` reports the error AND puts the
    /// store back — the prior token and every sibling (including the one
    /// already deleted) are restored, so a failed update never leaves the
    /// new token persisted with half-cleared grant metadata.
    #[tokio::test]
    async fn forge_token_update_restores_the_prior_credential_when_sibling_clear_fails() {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };

        let dir = crate::test_support::test_tempdir("settings-gitlab-token-sibling-fail");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let raw_secrets = InMemorySecretStore::default();
        let failing: Arc<dyn SecretStore> = Arc::new(FailingDeleteSecretStore {
            inner: raw_secrets.clone(),
            fail_delete_for: EXPIRES_AT_SECRET_ACCOUNT,
        });
        let secrets = AsyncSecretStore::new(failing);
        let svc = SettingsService::new(&store, &secrets, None);

        raw_secrets.store(SECRET_ACCOUNT, "glo_device").unwrap();
        raw_secrets
            .store(REFRESH_SECRET_ACCOUNT, "glr_device")
            .unwrap();
        raw_secrets.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();

        let err = svc
            .update(&json!([{ "path": SECRET_ACCOUNT, "value": "glpat-pasted" }]))
            .await
            .expect_err("the failed sibling clear must surface");
        assert!(matches!(err, Error::Internal(_)), "got {err:?}");
        assert_eq!(
            raw_secrets.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glo_device"),
            "the new token must not stay persisted behind a failed update"
        );
        assert_eq!(
            raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glr_device"),
            "the already-deleted sibling must be restored"
        );
        assert_eq!(
            raw_secrets
                .load(EXPIRES_AT_SECRET_ACCOUNT)
                .unwrap()
                .as_deref(),
            Some("1")
        );
        assert_eq!(
            secrets.load(SECRET_ACCOUNT).await.unwrap().as_deref(),
            Some("glo_device"),
            "the cache must reflect the restored token"
        );
    }

    /// An [`InMemorySecretStore`] whose `delete` of one account parks until the
    /// test releases it — models a backing-store delete that outlives the
    /// [`AsyncSecretStore`] write timeout and completes later.
    struct ParkedDeleteSecretStore {
        inner: InMemorySecretStore,
        park_delete_for: &'static str,
        pause: Arc<intentd_test_support::PausePoint>,
        done: std::sync::mpsc::Sender<()>,
    }
    impl SecretStore for ParkedDeleteSecretStore {
        fn load(&self, account: &str) -> Result<Option<String>> {
            self.inner.load(account)
        }
        fn store(&self, account: &str, value: &str) -> Result<()> {
            self.inner.store(account, value)
        }
        fn delete(&self, account: &str) -> Result<()> {
            if account == self.park_delete_for {
                self.pause.pause_blocking();
                self.inner.delete(account)?;
                let _ = self.done.send(());
                return Ok(());
            }
            self.inner.delete(account)
        }
    }

    /// A timed-out credential mutation must not keep the global revision gate
    /// while it waits for settlement. Ordinary settings still commit, and a
    /// failed mixed batch must not roll back a concurrent ordinary update.
    #[intent_test_macros::daemon_test]
    async fn parked_secret_write_does_not_block_unrelated_settings() {
        use intent_core::WorkspaceApi;
        use intent_sourcecontrol::gitlab_token::{REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT};

        let dir = crate::test_support::test_tempdir("settings-parked-write");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = Arc::new(SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
        let raw = InMemorySecretStore::default();
        raw.store(SECRET_ACCOUNT, "glo_device").unwrap();
        raw.store(REFRESH_SECRET_ACCOUNT, "glr_device").unwrap();
        let pause = intentd_test_support::PausePoint::new("sibling secret delete");
        let (done_tx, _done_rx) = std::sync::mpsc::channel();
        let secrets = Arc::new(AsyncSecretStore::with_timings(
            Arc::new(ParkedDeleteSecretStore {
                inner: raw.clone(),
                park_delete_for: REFRESH_SECRET_ACCOUNT,
                pause: pause.clone(),
                done: done_tx,
            }),
            Duration::from_secs(1),
            Duration::from_millis(30),
            Duration::from_secs(60),
            Duration::from_secs(60),
        ));
        let mut services = crate::Services::new_isolated(store).with_settings_registry(registry);
        services.secrets =
            intent_core::request_scope::ProcessLocal::renew(&services.secrets, secrets.clone());
        let writer = services.clone();
        let mut update = intent_core::spawn_daemon(async move {
            writer
                .settings_update(json!([
                    { "path": SECRET_ACCOUNT, "value": "glpat-new" },
                    { "path": "git.autoCommit", "value": false }
                ]))
                .await
        });
        pause.reached(&mut update).await;
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                while !secrets.timed_out(REFRESH_SECRET_ACCOUNT) {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("write timeout fired");
        assert!(
            !update.is_finished(),
            "the mutation is waiting for settlement"
        );

        let read = timeout(
            secrets.load_timeout,
            services.settings_get("git.autoCommit".into()),
        )
        .await;
        let concurrent = timeout(
            secrets.load_timeout,
            services.settings_update(json!([
                { "path": "git.autoCommit", "value": false }
            ])),
        )
        .await;
        // Release before asserting, so RED never strands a blocking worker.
        pause.release();
        let failure = update.await.unwrap().expect_err("sibling delete timed out");
        assert!(matches!(failure, Error::Internal(_)));
        let read = read
            .expect("unrelated settings.get must finish within the read timeout")
            .unwrap();
        assert_eq!(
            read["value"],
            json!(true),
            "uncommitted mixed changes stay hidden"
        );
        assert_eq!(read["revision"], json!(0));
        let concurrent = concurrent
            .expect("unrelated settings.update must finish within the read timeout")
            .unwrap();
        assert_eq!(concurrent["revision"], json!(1));
        let after = services
            .settings_get("git.autoCommit".into())
            .await
            .unwrap();
        assert_eq!(
            after["value"],
            json!(false),
            "rollback preserves the concurrent commit"
        );
        assert_eq!(after["revision"], json!(1));
        assert_eq!(
            raw.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glo_device")
        );
        assert_eq!(
            raw.load(REFRESH_SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glr_device")
        );
    }

    /// Opens a held secret write's pause point for good, at the latest on
    /// drop, so a failing assertion never strands the blocking worker.
    struct ReleaseWrite(Arc<intentd_test_support::PausePoint>);

    impl ReleaseWrite {
        fn release(&mut self) {
            self.0.open();
        }
    }

    impl Drop for ReleaseWrite {
        fn drop(&mut self) {
            self.release();
        }
    }

    struct ParkedSettingsWrite {
        inner: InMemorySecretStore,
        delete: bool,
        pause: Arc<intentd_test_support::PausePoint>,
        once: std::sync::atomic::AtomicBool,
    }

    impl ParkedSettingsWrite {
        fn park(&self, account: &str, delete: bool) {
            if account == intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT
                && self.delete == delete
                && self.once.swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                self.pause.pause_blocking();
            }
        }
    }

    impl SecretStore for ParkedSettingsWrite {
        fn load(&self, account: &str) -> Result<Option<String>> {
            self.inner.load(account)
        }
        fn store(&self, account: &str, value: &str) -> Result<()> {
            self.inner.store(account, value)?;
            self.park(account, false);
            Ok(())
        }
        fn delete(&self, account: &str) -> Result<()> {
            self.inner.delete(account)?;
            self.park(account, true);
            Ok(())
        }
    }

    async fn parked_settings_harness(
        delete: bool,
    ) -> (
        tempfile::TempDir,
        crate::Services,
        InMemorySecretStore,
        Arc<intentd_test_support::PausePoint>,
        ReleaseWrite,
        crate::events::Subscription,
    ) {
        let dir = crate::test_support::test_tempdir("settings-staged-write");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = Arc::new(SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
        let bus = crate::EventBus::new(store.clone());
        let sub = bus.subscribe(crate::events::SubscriptionFilter::default());
        let raw = InMemorySecretStore::default();
        raw.store(
            intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT,
            "old-token",
        )
        .unwrap();
        let entered = intentd_test_support::PausePoint::new("staged settings secret write");
        let secrets = Arc::new(ParkedSettingsWrite {
            inner: raw.clone(),
            delete,
            pause: entered.clone(),
            once: std::sync::atomic::AtomicBool::new(true),
        });
        let services = crate::Services::new_isolated(store)
            .with_secret_store(secrets)
            .with_settings_registry(registry)
            .with_event_bus(bus);
        (
            dir,
            services,
            raw,
            entered.clone(),
            ReleaseWrite(entered),
            sub,
        )
    }

    async fn shutdown_cancelled_settings_write(delete: bool, during_settle: bool) {
        use intent_core::WorkspaceApi;
        use intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT;

        let (_dir, mut services, raw, entered, mut release, _sub) =
            parked_settings_harness(delete).await;
        if during_settle {
            Arc::get_mut(
                intent_core::request_scope::ProcessLocal::get_mut(&mut services.secrets).unwrap(),
            )
            .unwrap()
            .write_timeout = Duration::from_millis(10);
        }
        let prior_volume = services
            .settings_get("notifications.volume".into())
            .await
            .unwrap()["value"]
            .clone();
        // This fixture has no group producers. Settle the unrelated idle lane
        // before admission so its first scheduling turn cannot masquerade as
        // ownership of the held settings write at the drain assertion.
        services.shutdown_group_persistence().await;
        let writer = services.clone();
        let request = intent_core::spawn_daemon(async move {
            if delete {
                writer.settings_reset(SECRET_ACCOUNT.into()).await
            } else {
                writer
                    .settings_update(json!([
                        { "path": "notifications.volume", "value": 0.75 },
                        { "path": SECRET_ACCOUNT, "value": "new-token" }
                    ]))
                    .await
            }
        });
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            entered.wait_reached(),
        )
        .await
        .expect("actual secret write entered");
        if during_settle {
            // The initial write timeout puts its handle into detached; the
            // settler takes it out before waiting. Observe that handoff, not
            // an arbitrary sleep that might cancel the wrong stage.
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                async {
                    loop {
                        let (timed_out, taken) = {
                            let state = services.secrets.state.lock().unwrap();
                            let timed_out = state.last_warn.contains_key(SECRET_ACCOUNT);
                            let taken = state.mutations.iter().any(|record| {
                                record.account == SECRET_ACCOUNT
                                    && record.settling.load(std::sync::atomic::Ordering::SeqCst) > 0
                            });
                            (timed_out, taken)
                        };
                        if timed_out && taken {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                },
            )
            .await
            .expect("settler owns the timed-out mutation");
        }
        request.abort();
        let _ = request.await;
        let shutdown = services.shutdown_store_writers();
        tokio::pin!(shutdown);
        let returned_early = tokio::select! {
            biased;
            () = &mut shutdown => true,
            () = std::future::ready(()) => false,
        };
        // Always release real blocking work, including when RED asserts below.
        release.release();
        if !returned_early {
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                &mut shutdown,
            )
            .await
            .expect("shutdown settles the cancelled settings owner");
        }
        assert!(
            !returned_early,
            "shutdown abandoned an admitted settings mutation"
        );
        assert_eq!(
            raw.load(SECRET_ACCOUNT).unwrap().as_deref(),
            if delete {
                None
            } else if during_settle {
                Some("old-token")
            } else {
                Some("new-token")
            },
        );
        let value = services
            .settings_get("notifications.volume".into())
            .await
            .unwrap();
        assert_eq!(
            value["value"],
            if delete || during_settle {
                prior_volume
            } else {
                json!(0.75)
            }
        );
    }

    #[intent_test_macros::daemon_test]
    async fn shutdown_retains_settings_update_after_caller_cancel() {
        shutdown_cancelled_settings_write(false, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn shutdown_retains_settings_reset_after_caller_cancel() {
        shutdown_cancelled_settings_write(true, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn shutdown_retains_settings_mutation_during_settle_cancel() {
        shutdown_cancelled_settings_write(false, true).await;
    }

    async fn parked_settings_success(delete: bool) {
        use intent_core::WorkspaceApi;
        use intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT;
        use std::task::Poll;

        let (_dir, services, raw, entered, mut release, mut sub) =
            parked_settings_harness(delete).await;
        let writer = services.clone();
        let mutation = intent_core::spawn_daemon(async move {
            if delete {
                writer.settings_reset(SECRET_ACCOUNT.into()).await
            } else {
                writer
                    .settings_update(json!([
                        { "path": "notifications.volume", "value": 0.75 },
                        { "path": SECRET_ACCOUNT, "value": "new-token" }
                    ]))
                    .await
            }
        });
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            entered.wait_reached(),
        )
        .await
        .expect("write parked");
        assert_eq!(
            raw.load(SECRET_ACCOUNT).unwrap().as_deref(),
            if delete { None } else { Some("new-token") }
        );

        // Drive snapshots until they actually wait on the in-flight secret.
        // Neither may return its backing value under the old revision, and a
        // waiting list must release earlier account locks before it parks.
        let mut list = services.settings_list();
        let mut get_secret = services.settings_get(SECRET_ACCOUNT.into());
        assert!(std::future::poll_fn(|cx| Poll::Ready(list.as_mut().poll(cx).is_pending())).await);
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(get_secret.as_mut().poll(cx).is_pending())).await
        );
        let ordinary = timeout(
            DEFAULT_LOAD_TIMEOUT,
            services.settings_get("notifications.volume".into()),
        )
        .await
        .expect("ordinary read is not blocked")
        .unwrap();
        assert_eq!(ordinary["value"], json!(0.5));
        assert_eq!(ordinary["revision"], json!(0));
        let ordinary_update = timeout(
            DEFAULT_LOAD_TIMEOUT,
            services.settings_update(json!([
                { "path": "git.autoCommit", "value": false }
            ])),
        )
        .await
        .expect("ordinary write is not blocked")
        .unwrap();
        assert_eq!(ordinary_update["revision"], json!(1));
        let other_secret = timeout(
            DEFAULT_LOAD_TIMEOUT,
            services.settings_update(json!([
                { "path": "linear.token", "value": "linear-new" }
            ])),
        )
        .await
        .expect("the waiting list does not block another account")
        .unwrap();
        assert_eq!(other_secret["revision"], json!(2));
        let other_get = timeout(
            DEFAULT_LOAD_TIMEOUT,
            services.settings_get("linear.token".into()),
        )
        .await
        .expect("another account can be read")
        .unwrap();
        assert_eq!(other_get["value"], json!(REDACTED_PLACEHOLDER));
        assert_eq!(other_get["revision"], json!(2));

        release.release();
        let committed = mutation.await.unwrap().unwrap();
        assert_eq!(committed["revision"], json!(3));
        let (list, get_secret) = tokio::join!(list, get_secret);
        let list = list.unwrap();
        let get_secret = get_secret.unwrap();
        assert_eq!(list["revision"], json!(3));
        assert_eq!(get_secret["revision"], json!(3));
        assert_eq!(
            get_secret["value"],
            if delete {
                Value::Null
            } else {
                json!(REDACTED_PLACEHOLDER)
            }
        );
        let volume = list["settings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["path"] == "notifications.volume")
            .unwrap();
        assert_eq!(
            volume["value"],
            if delete { json!(0.5) } else { json!(0.75) }
        );
        let expected = if delete {
            json!([{ "path": SECRET_ACCOUNT, "value": null }])
        } else {
            json!([
                { "path": "notifications.volume", "value": 0.75, "origin": "file" },
                { "path": SECRET_ACCOUNT, "value": REDACTED_PLACEHOLDER }
            ])
        };
        if !delete {
            assert_eq!(committed["applied"], expected);
        }
        for (revision, changes) in [
            (1, ordinary_update["applied"].clone()),
            (2, other_secret["applied"].clone()),
            (3, expected),
        ] {
            let events = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                sub.recv(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].event_type, "settings:changed");
            assert_eq!(
                events[0].data,
                json!({ "revision": revision, "changes": changes })
            );
        }
    }

    #[intent_test_macros::daemon_test]
    async fn parked_secret_update_preserves_snapshot_revision_and_event_order() {
        parked_settings_success(false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn parked_secret_reset_does_not_block_other_accounts_or_settings() {
        parked_settings_success(true).await;
    }

    #[intent_test_macros::daemon_test]
    async fn secret_update_revalidates_after_io_and_restores_on_commit_rejection() {
        use intent_core::WorkspaceApi;
        use intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT;
        let (_dir, services, raw, entered, mut release, mut sub) =
            parked_settings_harness(false).await;
        let writer = services.clone();
        let mutation = intent_core::spawn_daemon(async move {
            writer
                .settings_update(json!([
                    { "path": SECRET_ACCOUNT, "value": "new-token" },
                    { "path": "notifications.volume", "value": 0.75 }
                ]))
                .await
        });
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            entered.wait_reached(),
        )
        .await
        .unwrap();
        {
            let _revision = services.settings_revision_gate.write().await;
            services
                .settings_registry
                .as_ref()
                .unwrap()
                .pin("notifications.volume", json!(0.5), "TEST_PIN")
                .unwrap();
        }
        release.release();
        assert!(matches!(
            mutation.await.unwrap(),
            Err(Error::InvalidParams(_))
        ));
        assert_eq!(
            raw.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("old-token")
        );
        let snapshot = services
            .settings_get("notifications.volume".into())
            .await
            .unwrap();
        assert_eq!(snapshot["value"], json!(0.5));
        assert_eq!(snapshot["origin"], json!("flag"));
        assert_eq!(snapshot["revision"], json!(0));
        // A sentinel commit must be the first event: the rejected mixed batch
        // never announces its temporary credential or consumes a revision.
        services
            .settings_update(json!([{ "path": "git.autoCommit", "value": false }]))
            .await
            .unwrap();
        let events = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            sub.recv(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(events[0].data["revision"], json!(1));
        assert_eq!(
            events[0].data["changes"][0]["path"],
            json!("git.autoCommit")
        );
    }

    #[intent_test_macros::daemon_test]
    async fn parked_secret_compensation_keeps_account_ownership_without_global_gate() {
        use intent_core::WorkspaceApi;
        use intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT;
        struct RejectThenParkRollback {
            inner: InMemorySecretStore,
            registry: Arc<SettingsRegistry>,
            pause: Arc<intentd_test_support::PausePoint>,
        }
        impl SecretStore for RejectThenParkRollback {
            fn load(&self, path: &str) -> Result<Option<String>> {
                self.inner.load(path)
            }
            fn delete(&self, path: &str) -> Result<()> {
                self.inner.delete(path)
            }
            fn store(&self, path: &str, value: &str) -> Result<()> {
                if path == SECRET_ACCOUNT && value == "first-write" {
                    // Invalidate preflight after secret persistence started,
                    // forcing the final commit to compensate this credential.
                    self.registry
                        .pin("notifications.volume", json!(0.5), "TEST_PIN")?;
                } else if path == SECRET_ACCOUNT && value == "old-token" {
                    self.pause.pause_blocking();
                }
                self.inner.store(path, value)
            }
        }
        let dir = crate::test_support::test_tempdir("settings-parked-compensation");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = Arc::new(SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
        let raw = InMemorySecretStore::default();
        raw.store(SECRET_ACCOUNT, "old-token").unwrap();
        let entered = intentd_test_support::PausePoint::new("compensating rollback write");
        let mut release = ReleaseWrite(entered.clone());
        let services = crate::Services::new_isolated(store)
            .with_settings_registry(registry.clone())
            .with_secret_store(Arc::new(RejectThenParkRollback {
                inner: raw.clone(),
                registry,
                pause: entered.clone(),
            }));
        let writer = services.clone();
        let first = intent_core::spawn_daemon(async move {
            writer
                .settings_update(json!([
                    { "path": SECRET_ACCOUNT, "value": "first-write" },
                    { "path": "notifications.volume", "value": 0.75 }
                ]))
                .await
        });
        timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            entered.wait_reached(),
        )
        .await
        .expect("rollback parked");
        let mut second = services.settings_update(json!([
            { "path": SECRET_ACCOUNT, "value": "second-write" }
        ]));
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(
                second.as_mut().poll(cx).is_pending()
            ))
            .await
        );
        let unrelated = timeout(
            DEFAULT_LOAD_TIMEOUT,
            services.settings_update(json!([
                { "path": "git.autoCommit", "value": false }
            ])),
        )
        .await
        .expect("compensation must not hold the global gate")
        .unwrap();
        assert_eq!(unrelated["revision"], json!(1));
        assert_eq!(
            raw.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("first-write")
        );
        release.release();
        assert!(matches!(first.await.unwrap(), Err(Error::InvalidParams(_))));
        assert_eq!(second.await.unwrap()["revision"], json!(2));
        assert_eq!(
            raw.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("second-write"),
            "the first rollback must finish before a newer credential commits"
        );
    }

    #[intent_test_macros::daemon_test]
    async fn mixed_settings_validation_rejects_before_any_secret_write() {
        use intent_core::WorkspaceApi;
        struct CountWrites(std::sync::atomic::AtomicUsize);
        impl SecretStore for CountWrites {
            fn load(&self, _: &str) -> Result<Option<String>> {
                Ok(None)
            }
            fn store(&self, _: &str, _: &str) -> Result<()> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
            fn delete(&self, _: &str) -> Result<()> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }
        let dir = crate::test_support::test_tempdir("settings-preflight");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = Arc::new(SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
        registry
            .pin("notifications.volume", json!(0.5), "TEST_PIN")
            .unwrap();
        let raw = Arc::new(CountWrites(std::sync::atomic::AtomicUsize::new(0)));
        let services = crate::Services::new_isolated(store)
            .with_secret_store(raw.clone())
            .with_settings_registry(registry);
        for entry in [
            json!({ "path": "git.autoCommit", "value": "invalid" }),
            json!({ "path": "notifications.volume", "value": 0.75 }),
            json!({ "path": "providers.paths", "value": { "auggie": 42 } }),
            // Open provider maps must also reject embedded nulls before
            // any secret mutation.
            json!({ "path": "quickActions.providerSettings", "value": {
                "future-provider": { "option": null }
            } }),
        ] {
            let error = services
                .settings_update(json!([
                    { "path": "linear.token", "value": "must-not-be-written" }, entry
                ]))
                .await
                .expect_err("mixed batch rejects");
            assert!(matches!(error, Error::InvalidParams(_)), "{error:?}");
            assert_eq!(raw.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }

    /// Regression (intentd#2042 review, timeout half): a sibling delete that
    /// times out keeps running on the blocking pool. The rollback must wait
    /// for it to land before restoring the prior credential, or the late
    /// completion deletes the metadata the rollback just put back. The test
    /// releases the parked delete only after the timeout has fired and the
    /// rollback has claimed the still-running delete (or, on a regression,
    /// once the rollback restored the token without waiting).
    #[tokio::test]
    async fn forge_token_rollback_waits_for_a_timed_out_sibling_delete() {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };

        let dir = crate::test_support::test_tempdir("settings-gitlab-token-sibling-late");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let raw_secrets = InMemorySecretStore::default();
        raw_secrets.store(SECRET_ACCOUNT, "glo_device").unwrap();
        raw_secrets
            .store(REFRESH_SECRET_ACCOUNT, "glr_device")
            .unwrap();
        raw_secrets.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        let pause = intentd_test_support::PausePoint::new("sibling secret delete");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let parked: Arc<dyn SecretStore> = Arc::new(ParkedDeleteSecretStore {
            inner: raw_secrets.clone(),
            park_delete_for: REFRESH_SECRET_ACCOUNT,
            pause: pause.clone(),
            done: done_tx,
        });
        let secrets = AsyncSecretStore::with_timings(
            parked,
            Duration::from_secs(2),
            Duration::from_millis(30),
            Duration::from_secs(60),
            Duration::from_secs(60),
        );
        let svc = SettingsService::new(&store, &secrets, None);

        let entries = json!([{ "path": SECRET_ACCOUNT, "value": "glpat-pasted" }]);
        let update_finished = std::cell::Cell::new(false);
        let update = async {
            let result = svc.update(&entries).await;
            update_finished.set(true);
            result
        };
        let driver = async {
            pause.wait_reached().await;
            let rollback_claimed_delete = || {
                secrets.timed_out(REFRESH_SECRET_ACCOUNT)
                    && secrets.detached_len(REFRESH_SECRET_ACCOUNT) == 0
            };
            while !rollback_claimed_delete() && !update_finished.get() {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap().as_deref(),
                Some("glr_device"),
                "the parked delete must not have landed yet"
            );
            pause.release();
        };
        let (result, ()) = tokio::join!(update, driver);
        let err = result.expect_err("the timed-out sibling clear must surface");
        assert!(matches!(err, Error::Internal(_)), "got {err:?}");

        tokio::task::spawn_blocking(move || {
            done_rx.recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        })
        .await
        .unwrap()
        .expect("the parked delete must complete");
        assert_eq!(
            raw_secrets.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glo_device"),
            "the new token must not stay persisted behind a failed update"
        );
        assert_eq!(
            raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glr_device"),
            "the late timed-out delete must not remove the restored refresh sibling"
        );
        assert_eq!(
            raw_secrets
                .load(EXPIRES_AT_SECRET_ACCOUNT)
                .unwrap()
                .as_deref(),
            Some("1")
        );
        assert_eq!(
            secrets
                .load(REFRESH_SECRET_ACCOUNT)
                .await
                .unwrap()
                .as_deref(),
            Some("glr_device"),
            "the cache must reflect the restored sibling"
        );
        assert!(
            !secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab),
            "a clean in-cap rollback must clear the transient timeout quarantine"
        );
    }

    /// Regression (intentd#2042 review, bounded settle): a sibling delete
    /// still running past [`DEFAULT_SETTLE_TIMEOUT`] must not hang `update`
    /// and must not be blind-restored over — the update returns the
    /// unknown-state error, every account is left exactly as the failed write
    /// left it, and the still-running delete stays tracked for a later settle.
    #[tokio::test]
    async fn forge_token_rollback_gives_up_when_a_timed_out_sibling_delete_outlives_the_cap() {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };

        let dir = crate::test_support::test_tempdir("settings-gitlab-token-sibling-cap");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let raw_secrets = InMemorySecretStore::default();
        raw_secrets.store(SECRET_ACCOUNT, "glo_device").unwrap();
        raw_secrets
            .store(REFRESH_SECRET_ACCOUNT, "glr_device")
            .unwrap();
        raw_secrets.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        let pause = intentd_test_support::PausePoint::new("sibling secret delete");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let parked: Arc<dyn SecretStore> = Arc::new(ParkedDeleteSecretStore {
            inner: raw_secrets.clone(),
            park_delete_for: REFRESH_SECRET_ACCOUNT,
            pause: pause.clone(),
            done: done_tx,
        });
        let secrets = AsyncSecretStore::with_timings(
            parked,
            Duration::from_secs(2),
            Duration::from_secs(1),
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .with_settle_timeout(Duration::from_millis(100));
        let svc = SettingsService::new(&store, &secrets, None);

        let entries = json!([{ "path": SECRET_ACCOUNT, "value": "glpat-pasted" }]);
        // The delete stays parked until after the update has answered, so an
        // update that waits for it instead of the settle cap hangs here.
        let err = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            svc.update(&entries),
        )
        .await
        .expect("update must return once the settle cap expires, not wait for the delete")
        .expect_err("the timed-out sibling clear must surface");
        match &err {
            Error::Internal(msg) => assert!(
                msg.contains("credential state is unknown"),
                "expected the unknown-state error, got {msg:?}"
            ),
            other => panic!("expected Error::Internal, got {other:?}"),
        }
        assert_eq!(pause.arrivals(), 1, "the sibling delete must have parked");
        assert_eq!(
            secrets.detached_len(REFRESH_SECRET_ACCOUNT),
            1,
            "the still-running delete must stay tracked for a later settle"
        );
        assert_eq!(
            raw_secrets.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glpat-pasted"),
            "no restore may be attempted while the delete is still running"
        );
        assert_eq!(
            raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glr_device"),
            "the parked delete must not have landed"
        );
        assert_eq!(
            raw_secrets
                .load(EXPIRES_AT_SECRET_ACCOUNT)
                .unwrap()
                .as_deref(),
            Some("1"),
            "the sibling clear stops at the first failure, so later siblings are untouched"
        );
        assert!(
            secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab),
            "a past-cap sibling delete must quarantine the GitLab credential group"
        );
        assert!(
            !secrets.is_forge_quarantined(ForgeCredentialGroup::Github),
            "quarantining GitLab must not affect GitHub"
        );

        pause.release();
        tokio::task::spawn_blocking(move || {
            done_rx.recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        })
        .await
        .unwrap()
        .expect("the parked delete must complete once released");
        assert!(
            secrets
                .settle_detached(REFRESH_SECRET_ACCOUNT)
                .await
                .unwrap(),
            "a later settle must still claim the late delete"
        );
        assert_eq!(
            raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap().as_deref(),
            None,
            "the late delete landed after the update had already given up"
        );
        assert!(
            secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab),
            "settling the late delete without an explicit reconciliation must keep quarantine active"
        );
    }

    /// Regression (#5554): a quarantined forge credential must not be skipped as
    /// unchanged when the caller retries the same token value, must refuse to
    /// clear quarantine while a detached write is still parked, and must clear
    /// quarantine once the parked write settles and reconciliation completes.
    #[tokio::test]
    async fn forge_quarantine_reconciles_on_same_value_retry_and_reset_only_after_settle() {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };

        let dir = crate::test_support::test_tempdir("settings-gitlab-quarantine-reconcile");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let raw_secrets = InMemorySecretStore::default();
        raw_secrets.store(SECRET_ACCOUNT, "glo_device").unwrap();
        raw_secrets
            .store(REFRESH_SECRET_ACCOUNT, "glr_device")
            .unwrap();
        raw_secrets.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        let pause = intentd_test_support::PausePoint::new("sibling secret delete");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let parked: Arc<dyn SecretStore> = Arc::new(ParkedDeleteSecretStore {
            inner: raw_secrets.clone(),
            park_delete_for: REFRESH_SECRET_ACCOUNT,
            pause: pause.clone(),
            done: done_tx,
        });
        let secrets = AsyncSecretStore::with_timings(
            parked,
            Duration::from_secs(2),
            Duration::from_secs(1),
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .with_settle_timeout(Duration::from_millis(100));
        let svc = SettingsService::new(&store, &secrets, None);

        let entries = json!([{ "path": SECRET_ACCOUNT, "value": "glpat-pasted" }]);
        assert!(svc.update(&entries).await.is_err());
        pause.wait_reached().await;
        assert!(secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab));

        // While the detached delete is still parked, retrying the same token
        // value or resetting must fail to settle and leave quarantine active.
        assert!(
            svc.update(&entries).await.is_err(),
            "same-value retry must not skip reconciliation while quarantined"
        );
        assert!(secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab));
        assert!(
            svc.reset_with_change(SECRET_ACCOUNT).await.is_err(),
            "reset must not clear quarantine while a detached delete is still parked"
        );
        assert!(secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab));

        // Release the parked delete and open the pause point so the subsequent
        // retry can finish clearing siblings cleanly.
        pause.open();
        tokio::task::spawn_blocking(move || {
            done_rx.recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        })
        .await
        .unwrap()
        .expect("the parked delete must finish");

        // Now retrying the exact same value reconciles the partial state:
        // it settles the late delete, re-writes the PAT, clears expiresAt, and
        // clears quarantine.
        svc.update(&entries)
            .await
            .expect("retrying the same token value after settle must reconcile");
        assert!(
            !secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab),
            "clean reconciliation must clear quarantine"
        );
        assert_eq!(
            raw_secrets.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glpat-pasted")
        );
        assert_eq!(raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(raw_secrets.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
    }

    /// Regression (#5554): a clean rollback of a failed retry against an
    /// already-quarantined credential must preserve the pre-existing quarantine,
    /// whereas an explicit reset clears both orphaned siblings and quarantine.
    #[tokio::test]
    async fn forge_quarantine_survives_failed_retry_rollback_and_clears_on_reset() {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };

        struct FailDeleteOnFlag {
            inner: InMemorySecretStore,
            fail_delete_for: &'static str,
            fail: std::sync::atomic::AtomicBool,
        }
        impl SecretStore for FailDeleteOnFlag {
            fn load(&self, account: &str) -> Result<Option<String>> {
                self.inner.load(account)
            }
            fn store(&self, account: &str, value: &str) -> Result<()> {
                self.inner.store(account, value)
            }
            fn delete(&self, account: &str) -> Result<()> {
                if account == self.fail_delete_for
                    && self.fail.load(std::sync::atomic::Ordering::SeqCst)
                {
                    return Err(Error::Internal("injected sibling delete error".into()));
                }
                self.inner.delete(account)
            }
            fn restore_if_unchanged(
                &self,
                guard: &str,
                written: &[&str],
                restore: &[(&str, Option<&str>)],
            ) -> Result<bool> {
                self.inner.restore_if_unchanged(guard, written, restore)
            }
        }

        let dir = crate::test_support::test_tempdir("settings-gitlab-quarantine-rollback");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let raw_secrets = InMemorySecretStore::default();
        raw_secrets.store(SECRET_ACCOUNT, "glpat-partial").unwrap();
        raw_secrets.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        let backend = Arc::new(FailDeleteOnFlag {
            inner: raw_secrets.clone(),
            fail_delete_for: REFRESH_SECRET_ACCOUNT,
            fail: std::sync::atomic::AtomicBool::new(true),
        });
        let secrets = AsyncSecretStore::new(backend.clone());
        secrets.quarantine_forge_credential(
            ForgeCredentialGroup::Gitlab,
            "prior timed-out write left partial metadata",
        );
        let svc = SettingsService::new(&store, &secrets, None);

        let entries = json!([{ "path": SECRET_ACCOUNT, "value": "glpat-retry" }]);
        assert!(svc.update(&entries).await.is_err());
        assert!(
            secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab),
            "rolling back a failed retry must not clear a pre-existing quarantine"
        );

        backend
            .fail
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let (_, changed) = svc
            .reset_with_change(SECRET_ACCOUNT)
            .await
            .expect("reset must reconcile quarantined credential");
        assert!(changed);
        assert!(
            !secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab),
            "clean reset must clear quarantine"
        );
        assert_eq!(raw_secrets.load(SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(raw_secrets.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
    }

    /// Regression (#5554): a synchronous mid-write failure inside a multi-step
    /// forge group mutation (`mutate_gitlab` / `mutate_forge_group`) must
    /// quarantine the affected forge group until a clean group write or revoke
    /// reconciles it.
    #[tokio::test]
    async fn forge_quarantine_set_when_group_mutation_fails_synchronously_and_clears_on_clean_write(
    ) {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };

        struct RejectBeforeWrite;
        impl intent_sourcecontrol::gitlab_auth::GitlabWriteObserver for RejectBeforeWrite {
            fn before_write(&self) -> intent_sourcecontrol::Result<()> {
                Err(intent_sourcecontrol::Error::AdmissionRetired)
            }
            fn verified_user(&self, _: Option<intent_sourcecontrol::GitlabUser>) {}
            fn persisted_credential(&self, _: &str, _: Option<&str>, _: Option<u64>) {}
            fn settled(&self, _: intent_sourcecontrol::gitlab_auth::GitlabWriteOutcome) {}
        }

        let raw_secrets = Arc::new(InMemorySecretStore::default());
        raw_secrets.store(SECRET_ACCOUNT, "glo_device").unwrap();
        raw_secrets
            .store(REFRESH_SECRET_ACCOUNT, "glr_device")
            .unwrap();
        raw_secrets.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        let secrets = AsyncSecretStore::new(raw_secrets.clone());

        let partial_store = raw_secrets.clone();
        let err = secrets
            .mutate_gitlab(move || {
                partial_store.store(SECRET_ACCOUNT, "glpat-partial")?;
                Err(Error::Internal("injected sibling clear failure".into()))
            })
            .await
            .expect_err("mid-write failure must surface");
        assert!(matches!(err, Error::Internal(_)), "got {err:?}");
        assert!(
            secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab),
            "a synchronous partial failure in mutate_forge_group must quarantine GitLab"
        );
        assert!(
            !secrets.is_forge_quarantined(ForgeCredentialGroup::Github),
            "quarantining GitLab must not affect GitHub"
        );

        let clean_store = raw_secrets.clone();
        secrets
            .mutate_gitlab(move || {
                clean_store.delete(SECRET_ACCOUNT)?;
                clean_store.delete(REFRESH_SECRET_ACCOUNT)?;
                clean_store.delete(EXPIRES_AT_SECRET_ACCOUNT)
            })
            .await
            .expect("clean group revoke must reconcile and clear quarantine");
        assert!(
            !secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab),
            "clean group mutation must clear quarantine"
        );
        assert_eq!(raw_secrets.load(SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(raw_secrets.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(raw_secrets.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);

        // A pre-write observer refusal (e.g. a stale reservation rejected
        // before touching the store) must NOT quarantine an intact credential.
        let dir = crate::test_support::test_tempdir("settings-gitlab-prewrite-refusal");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let file_store = intent_core::FileSecretStore::with_path(dir.path().join("secrets.json"));
        let gate = crate::source_control_auth_ops::new_gitlab_credential_gate(store);
        let guard = gate.lock().await;
        let refusal = secrets
            .persist_gitlab_pat_observed(
                file_store,
                intent_sourcecontrol::SecretString::from("glpat-stale".to_string()),
                guard.lease(),
                Some(Arc::new(RejectBeforeWrite)),
            )
            .await
            .expect_err("pre-write refusal must surface");
        assert!(matches!(refusal, Error::Internal(_)), "got {refusal:?}");
        assert!(
            !secrets.is_forge_quarantined(ForgeCredentialGroup::Gitlab),
            "a pre-write refusal that never touched the store must not quarantine GitLab"
        );
    }

    /// Regression (intentd#2036 review): a `sourceControl.github.token`
    /// written through `settings.update` replaces a device-flow token with a
    /// PAT, so the `sourceControl.github.tokenMethod` marker the device flow
    /// wrote must be cleared — `sourceControl.authStatus` reports `"pat"`
    /// for it, not `"device"`. Other secrets have no siblings.
    #[tokio::test]
    async fn github_token_written_via_settings_clears_the_device_method_marker() {
        use crate::github_auth_ops::SECRET_ACCOUNT;
        use crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT;

        let dir = crate::test_support::test_tempdir("settings-github-token-marker");
        let store = Store::open(&dir.path().join("state.db"))
            .await
            .expect("open store");
        let raw_secrets = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(raw_secrets.clone());
        let svc = SettingsService::new(&store, &secrets, None);

        raw_secrets.store(SECRET_ACCOUNT, "gho_device").unwrap();
        raw_secrets
            .store(GITHUB_TOKEN_METHOD_ACCOUNT, "device")
            .unwrap();
        raw_secrets.store("linear.token", "lin_1").unwrap();

        svc.update(&json!([{ "path": SECRET_ACCOUNT, "value": "ghp_pasted" }]))
            .await
            .expect("store the pat");
        assert_eq!(
            raw_secrets.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("ghp_pasted")
        );
        assert_eq!(
            raw_secrets.load(GITHUB_TOKEN_METHOD_ACCOUNT).unwrap(),
            None,
            "the device marker must not outlive the token it described"
        );

        // A secret without siblings touches nothing else.
        raw_secrets
            .store(GITHUB_TOKEN_METHOD_ACCOUNT, "device")
            .unwrap();
        svc.update(&json!([{ "path": "linear.token", "value": "lin_2" }]))
            .await
            .expect("store another secret");
        assert_eq!(
            raw_secrets
                .load(GITHUB_TOKEN_METHOD_ACCOUNT)
                .unwrap()
                .as_deref(),
            Some("device")
        );

        let (_, changed) = svc.reset_with_change(SECRET_ACCOUNT).await.expect("reset");
        assert!(changed);
        assert_eq!(raw_secrets.load(SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(raw_secrets.load(GITHUB_TOKEN_METHOD_ACCOUNT).unwrap(), None);
    }

    /// Regression (intent#4383): the placeholder on a sensitive path with
    /// **no** stored secret is `-32602`, and the whole batch is rejected
    /// atomically — a sibling non-sensitive change in the same batch is not
    /// applied (registry key stays at its default, config.toml untouched).
    #[tokio::test]
    async fn update_with_redaction_placeholder_and_no_secret_rejects_whole_batch() {
        let tag = uuid::Uuid::new_v4();
        let tmp =
            std::env::temp_dir().join(format!("intentd-settings-placeholder-reject-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-placeholder-reject-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let raw_secrets = Arc::new(InMemorySecretStore::default());
        let secrets: Arc<dyn SecretStore> = raw_secrets.clone();
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        let err = svc
            .update(&json!([
                { "path": "git.autoCommit", "value": false },
                { "path": "linear.token", "value": REDACTED_PLACEHOLDER },
            ]))
            .await
            .expect_err("placeholder without a stored secret must be rejected");
        assert!(
            matches!(err, Error::InvalidParams(_)),
            "expected Error::InvalidParams, got {err:?}"
        );
        assert_eq!(
            raw_secrets.load("linear.token").expect("load"),
            None,
            "the placeholder must never be stored as a secret"
        );
        let got = svc.get("git.autoCommit").await.expect("get sibling");
        assert_eq!(got["value"], json!(true), "sibling change must not apply");
        assert_eq!(got["origin"], json!("default"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!text.contains("autoCommit"), "{text}");

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// `max_concurrent_agents` reads the effective `agents.maxConcurrent`:
    /// positive value → explicit override; 0 (the schema default) → `None`
    /// (fallback to `default_process_cap()`). Negative / garbled values are
    /// rejected by the registry's typed validation before ever reaching here.
    #[test]
    fn max_concurrent_agents_resolves_override_or_auto() {
        // Default (0) → None (auto).
        let mut settings = SettingsFile::default();
        assert_eq!(max_concurrent_agents(&settings), None);

        // Positive integer → Some(cap).
        settings.agents.max_concurrent = 12;
        assert_eq!(max_concurrent_agents(&settings), Some(12));
    }

    /// `agents.memoryBudgetMb` is a TOML-backed bounded number, and
    /// `agent_memory_budget_bytes` resolves the absent/0/positive
    /// matrix (monorepo#2063): absent = auto (resolves to the recommended budget
    /// derived from system RAM), explicit 0 = off (a 0 must stay `None` rather
    /// than becoming a 0-byte budget that would refuse every spawn), positive =
    /// MB converted to bytes. The default is the absent key, and the catalog
    /// advertises the budget auto resolves to on this host as `default_value`
    /// so a client can tell auto apart from an explicit 0 while `value` is
    /// null.
    #[test]
    fn agent_memory_budget_matrix_absent_auto_zero_off_positive_bytes() {
        use crate::agent_manager::recommended_memory_budget_bytes;
        let def = find_definition("agents.memoryBudgetMb")
            .expect("agents.memoryBudgetMb missing from catalog");
        assert!(!def.sensitive);
        assert_eq!(def.category, "agents");
        let SettingType::Number { min, max } = def.ty else {
            panic!("agents.memoryBudgetMb is not a number");
        };
        assert_eq!(min, Some(0.0));
        // The max is the detected RAM bound, not a static figure — assert the
        // catalog carries whatever this host resolves to, and that it is a
        // usable range rather than a degenerate 0..0.
        assert_eq!(max, Some(memory_budget_max_mb()));
        assert!(max.expect("bounded") > 0.0);
        assert_eq!(
            def.default_value,
            Some(json!(memory_budget_default_mb())),
            "the default advertises the auto budget for this host"
        );
        assert!(
            memory_budget_default_mb() > 0.0,
            "auto never resolves to off, so the advertised default is never 0"
        );
        assert!(KNOWN_PATHS.contains(&"agents.memoryBudgetMb"));

        let mut settings = SettingsFile::default();
        assert_eq!(settings.agents.memory_budget_mb, None);
        // Absent key resolves to recommended budget. Test with 48 GB RAM.
        let total_ram = 48 * 1024 * 1024 * 1024;
        assert_eq!(
            agent_memory_budget_bytes(&settings, total_ram),
            Some(recommended_memory_budget_bytes(total_ram)),
        );

        settings.agents.memory_budget_mb = Some(0);
        assert_eq!(agent_memory_budget_bytes(&settings, total_ram), None);

        settings.agents.memory_budget_mb = Some(20_480);
        assert_eq!(
            agent_memory_budget_bytes(&settings, total_ram),
            Some(20 * 1024 * 1024 * 1024),
        );
    }

    /// The `agents.memoryBudgetMb` catalog max is the machine's own RAM in MB
    /// where detection works, and the static fallback where it does not —
    /// a slider running to 1 TB on a 48 GB seat is unusable. Both branches are
    /// exercised through the injectable form, since detection on this host
    /// always succeeds; a zero reading is treated as undetected so the max
    /// never collapses onto the minimum.
    #[test]
    #[expect(clippy::float_cmp)] // asserting exact literals round-tripped through config parsing
    fn memory_budget_max_tracks_detected_ram_with_static_fallback() {
        assert_eq!(
            memory_budget_max_mb_for(Some(48 * 1024 * 1024 * 1024)),
            49_152.0
        );
        assert_eq!(
            memory_budget_max_mb_for(Some(16 * 1024 * 1024 * 1024)),
            16_384.0
        );
        assert_eq!(
            memory_budget_max_mb_for(None),
            MEMORY_BUDGET_MAX_MB_FALLBACK
        );
        assert_eq!(
            memory_budget_max_mb_for(Some(0)),
            MEMORY_BUDGET_MAX_MB_FALLBACK
        );
        // A seat larger than the parse bound is clamped to it: advertising
        // 1,048,576 on a 1 TiB host would be a max the write path rejects.
        assert_eq!(
            memory_budget_max_mb_for(Some(1024 * 1024 * 1024 * 1024)),
            MEMORY_BUDGET_MAX_MB_FALLBACK
        );

        // The wired-up form agrees with the injectable one on this host, fed
        // from the same reading boot installs the auto budget from.
        assert_eq!(
            memory_budget_max_mb(),
            memory_budget_max_mb_for(host_total_memory_bytes()),
        );
    }

    /// The `agents.memoryBudgetMb` catalog default is the budget the absent
    /// key resolves to — `recommended_memory_budget_bytes` in MB — so what
    /// `settings.get` advertises as `defaultValue` is what boot installs when
    /// the key is absent: `(RAM − 8 GB) / 2` floored at 4 GB, and the 4 GB
    /// floor where RAM is undetected (boot sees a 0 total there too). It is
    /// never 0, because auto never resolves to off.
    ///
    /// Both sides read [`host_total_memory_bytes`], so the agreement asserted
    /// here holds on every platform `sysinfo` detects RAM on — not only where
    /// the older Linux/macOS probe did, which left Windows advertising the
    /// 4,096 MB floor while boot installed the real recommendation.
    #[test]
    // Asserting exact whole-valued MB figures; the MiB count fits in f64 exactly.
    #[expect(clippy::float_cmp, clippy::cast_precision_loss)]
    fn memory_budget_default_is_the_auto_budget_in_mb() {
        use crate::agent_manager::recommended_memory_budget_bytes;
        assert_eq!(
            memory_budget_default_mb_for(Some(48 * 1024 * 1024 * 1024)),
            20_480.0
        );
        assert_eq!(
            memory_budget_default_mb_for(Some(16 * 1024 * 1024 * 1024)),
            4_096.0
        );
        assert_eq!(memory_budget_default_mb_for(Some(0)), 4_096.0);
        assert_eq!(memory_budget_default_mb_for(None), 4_096.0);

        // The wired-up form agrees with the injectable one and with the byte
        // figure boot installs on this host — clamped to the catalog max, as
        // the advertised default is (a sub-4 GiB or >~2 TiB host binds it).
        let detected = host_total_memory_bytes();
        assert_eq!(
            memory_budget_default_mb(),
            memory_budget_default_mb_for(detected)
        );
        let settings = SettingsFile::default();
        let installed = agent_memory_budget_bytes(&settings, detected.unwrap_or(0))
            .expect("absent key resolves to a budget");
        assert_eq!(
            installed,
            recommended_memory_budget_bytes(detected.unwrap_or(0))
        );
        assert_eq!(
            memory_budget_default_mb(),
            ((installed / (1024 * 1024)) as f64).min(memory_budget_max_mb_for(detected))
        );
        assert!(memory_budget_default_mb() > 0.0);
    }

    /// `defaultValue` never exceeds the catalog `max` it ships beside: above
    /// roughly 2 TiB the recommendation `(RAM − 8 GiB) / 2` outgrows the
    /// 1,024,000 MB parse bound the max is capped at, and unclamped the catalog
    /// would advertise a default its own numeric schema rejects — a figure no
    /// client could write back through `settings.update`.
    #[test]
    // Asserting exact whole-valued MB figures; the MiB count fits in f64 exactly.
    #[expect(clippy::float_cmp)]
    fn memory_budget_default_is_clamped_to_the_catalog_max() {
        const TIB: u64 = 1024 * 1024 * 1024 * 1024;
        const GIB: u64 = 1024 * 1024 * 1024;

        // 3 TiB: the unclamped recommendation is 1,568,768 MB.
        assert_eq!(
            memory_budget_default_mb_for(Some(3 * TIB)),
            MEMORY_BUDGET_MAX_MB_FALLBACK
        );
        assert_eq!(
            memory_budget_default_mb_for(Some(3 * TIB)),
            memory_budget_max_mb_for(Some(3 * TIB))
        );
        // 2 TiB exactly: 1,044,480 MB unclamped, already above the bound.
        assert_eq!(
            memory_budget_default_mb_for(Some(2 * TIB)),
            MEMORY_BUDGET_MAX_MB_FALLBACK
        );
        // 1 TiB: the max is capped but the 520,192 MB recommendation is not.
        assert_eq!(memory_budget_default_mb_for(Some(TIB)), 520_192.0);

        // Sub-12 GiB hosts follow the small-host budget (intent-hq/intent#9809),
        // which stays under the RAM-sized max: 2 GiB → max(1 GiB / 2, 512 MiB).
        assert_eq!(memory_budget_default_mb_for(Some(2 * GIB)), 512.0);

        for total in [
            None,
            Some(0),
            Some(2 * GIB),
            Some(16 * GIB),
            Some(TIB),
            Some(3 * TIB),
        ] {
            assert!(
                memory_budget_default_mb_for(total) <= memory_budget_max_mb_for(total),
                "default above max for {total:?}"
            );
        }

        // ...and on this host, where the catalog actually ships the pair.
        let def = find_definition("agents.memoryBudgetMb").expect("in catalog");
        let SettingType::Number { max: Some(max), .. } = &def.ty else {
            panic!("agents.memoryBudgetMb is a bounded number");
        };
        let default = def.default_value.as_ref().and_then(Value::as_f64);
        assert_eq!(default, Some(memory_budget_default_mb()));
        assert!(default.expect("advertised") <= *max);
        def.validate(&json!(default))
            .expect("the advertised default must pass the catalog's own schema");
    }

    /// The catalog bound may be tighter than the `config.toml` parse bound but
    /// must never be looser, and the direction is load-bearing in both senses:
    ///
    /// - **Never looser** — everything the catalog advertises as settable must
    ///   survive the write path. `settings.update` re-validates through
    ///   `SettingsFile::validate` inside `SettingsRegistry::apply`, so a max
    ///   above the parse bound would advertise values that path rejects.
    /// - **May be tighter** — a config copied from a larger seat must still
    ///   parse here (tightening the parse bound would fail `Config::resolve`
    ///   and refuse to boot), while `settings.update` declines to newly create
    ///   a budget the admission gate could never fire on. The cost a client
    ///   tolerates is a reported `value` above the advertised `max`.
    ///
    /// The host-independent half is asserted unconditionally; the window that
    /// demonstrates the tighter-than case only exists on a seat smaller than
    /// the parse bound, which is every real one but need not be assumed.
    #[test]
    // The advertised max is a small whole-valued float: casts are exact.
    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    fn memory_budget_catalog_bound_is_never_looser_than_the_parse_bound() {
        let def = find_definition("agents.memoryBudgetMb").expect("in catalog");
        let max = memory_budget_max_mb();

        assert!(
            max <= MEMORY_BUDGET_MAX_MB_FALLBACK,
            "catalog advertised {max} above the parse bound — settings.update would accept a \
             value SettingsFile::validate then rejects in SettingsRegistry::apply",
        );

        // Whatever the catalog advertises as its ceiling must be settable
        // through both gates the write path runs.
        def.validate(&json!(max))
            .expect("the advertised max must pass catalog validation");
        SettingsFile::parse_str(&format!("[agents]\nmemoryBudgetMb = {}\n", max as u64))
            .expect("the advertised max must pass the config.toml parse bound");

        // Tighter-than case: a value in the gap parses but is refused by the API.
        if max < MEMORY_BUDGET_MAX_MB_FALLBACK {
            let over_ram = max + 1.0;
            def.validate(&json!(over_ram))
                .expect_err("settings.update must reject a budget above this machine's RAM");
            let parsed = SettingsFile::parse_str(&format!(
                "[agents]\nmemoryBudgetMb = {}\n",
                over_ram as u64
            ))
            .expect("a config.toml from a larger seat must still parse, not refuse to boot");
            assert_eq!(parsed.agents.memory_budget_mb, Some(over_ram as u32));
        }
    }

    /// `agents.acpNodeMaxOldSpaceMb` is a TOML-backed bounded number (default
    /// 8192, min 1024, max 65536) whose default is the *absent* key: the
    /// catalog advertises the default the spawn path resolves to, while the
    /// registry reads `null` until the key is written. It persists through
    /// `settings.update` to config.toml (never `SQLite`) and rejects
    /// out-of-range values.
    #[tokio::test]
    #[expect(clippy::float_cmp)] // asserting exact literal bounds from the setting definition
    async fn agents_acp_node_max_old_space_mb_round_trip_via_registry() {
        let path = "agents.acpNodeMaxOldSpaceMb";
        let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(min),
                max: Some(max)
            } if min == 1024.0 && max == 65_536.0
        ));
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "agents");
        assert_eq!(def.label, "ACP Node heap limit (MB)");
        assert_eq!(def.default_value, Some(json!(8192.0)));
        assert_eq!(
            intent_core::config::DEFAULT_ACP_NODE_MAX_OLD_SPACE_MB,
            8192,
            "catalog default must track the shipped constant"
        );
        assert!(
            def.description
                .contains("INTENTD_ACP_NODE_MAX_OLD_SPACE_MB"),
            "description names the env override"
        );
        assert!(KNOWN_PATHS.contains(&path));

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-acpheap-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-acpheap-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // Absent key: `null` value with `default` origin; the catalog default
        // is what the spawn path resolves to.
        let got = svc.get(path).await.expect("get default");
        assert_eq!(got["value"], serde_json::Value::Null);
        assert_eq!(got["origin"], json!("default"));
        assert_eq!(got["definition"]["defaultValue"], json!(8192.0));
        assert_eq!(
            registry
                .snapshot()
                .effective
                .agents
                .acp_node_max_old_space_mb,
            None
        );
        let listed = svc.list().await.expect("list");
        assert!(
            listed["settings"]
                .as_array()
                .expect("list is an array")
                .iter()
                .any(|entry| entry["path"] == json!(path)),
            "settings.list must carry the new path"
        );

        // An updated cap persists to config.toml with `file` origin, never SQLite.
        svc.update(&json!([{ "path": path, "value": 16384 }]))
            .await
            .expect("update to 16384");
        let got = svc.get(path).await.expect("get updated");
        assert_eq!(got["value"], json!(16_384.0));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("acpNodeMaxOldSpaceMb = 16384"), "{text}");
        assert_eq!(
            store.get_setting(path).await.expect("read settings table"),
            None,
            "TOML-backed keys must never write a SQLite settings row"
        );
        assert_eq!(
            registry
                .snapshot()
                .effective
                .agents
                .acp_node_max_old_space_mb,
            Some(16_384)
        );
        let reloaded = SettingsRegistry::load(&config_path).expect("reload registry");
        assert_eq!(reloaded.get(path), Some(json!(16_384)));

        // Out-of-range and wrong-type values are rejected.
        svc.update(&json!([{ "path": path, "value": 65_537 }]))
            .await
            .expect_err("over max must be rejected");
        svc.update(&json!([{ "path": path, "value": 1023 }]))
            .await
            .expect_err("under min must be rejected");
        svc.update(&json!([{ "path": path, "value": 0 }]))
            .await
            .expect_err("0 is not an off value here");
        svc.update(&json!([{ "path": path, "value": "8192" }]))
            .await
            .expect_err("non-number must be rejected");
        let got = svc.get(path).await.expect("get after rejected updates");
        assert_eq!(
            got["value"],
            json!(16_384.0),
            "rejected writes leave the value untouched"
        );

        // Reset removes the key and restores the absent default.
        let reset = svc.reset(path).await.expect("reset");
        assert_eq!(reset["value"], serde_json::Value::Null);
        let got = svc.get(path).await.expect("get after reset");
        assert_eq!(got["value"], serde_json::Value::Null);
        assert_eq!(got["origin"], json!("default"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!text.contains("acpNodeMaxOldSpaceMb"), "{text}");

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// The shipped idle-reap default is 10 minutes (lowered from 30,
    /// monorepo#2109) and the catalog advertises the same constant the
    /// config-file layer defaults to — the two drifting apart is exactly how
    /// the FE ends up showing a default the daemon does not use. `0` stays
    /// valid as the disable value.
    #[test]
    fn idle_reap_catalog_default_matches_the_shipped_constant() {
        let def = find_definition("agents.idleReapMinutes")
            .expect("agents.idleReapMinutes missing from catalog");
        assert_eq!(intent_core::config::DEFAULT_IDLE_REAP_MINUTES, 10);
        assert_eq!(def.default_value, Some(json!(10.0)));
        assert_eq!(
            SettingsFile::default().agents.idle_reap_minutes,
            intent_core::config::DEFAULT_IDLE_REAP_MINUTES,
        );
        assert!(matches!(def.ty, SettingType::Number { min: Some(0.0), .. }));
        def.validate(&json!(0)).expect("0 disables idle reaping");
    }

    /// `agents.maxConcurrentAdapters` is a bounded catalog entry with no
    /// "auto" and no unlimited value, and the resolver never yields `0` —
    /// a zero that slipped past the schema would deadlock every adapter run,
    /// so it falls back to the shipped default instead (monorepo#2062).
    #[test]
    fn max_concurrent_adapters_catalog_entry_and_resolver() {
        let def = find_definition("agents.maxConcurrentAdapters")
            .expect("agents.maxConcurrentAdapters missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "agents");
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(1.0),
                max: Some(64.0)
            }
        ));
        assert_eq!(def.default_value, Some(json!(6.0)));
        assert!(
            def.description.contains("daemon restart"),
            "description must state the restart requirement: {}",
            def.description
        );
        assert!(KNOWN_PATHS.contains(&"agents.maxConcurrentAdapters"));

        let mut settings = SettingsFile::default();
        assert_eq!(
            max_concurrent_adapters(&settings),
            intent_core::config::DEFAULT_MAX_CONCURRENT_ADAPTERS
        );
        settings.agents.max_concurrent_adapters = 4;
        assert_eq!(max_concurrent_adapters(&settings), 4);
        settings.agents.max_concurrent_adapters = 0;
        assert_eq!(
            max_concurrent_adapters(&settings),
            intent_core::config::DEFAULT_MAX_CONCURRENT_ADAPTERS,
            "a 0 must never reach the semaphore as an unbounded cap"
        );
    }

    /// `agents.maxTopLevelAgents` is a TOML-backed bounded number (minimum 1,
    /// no unlimited value, default 20) registered in `KNOWN_PATHS`, and its
    /// catalog default matches the schema default so the FE never shows a
    /// default the daemon does not use.
    #[test]
    fn max_top_level_agents_catalog_entry_is_toml_backed() {
        let def = find_definition("agents.maxTopLevelAgents")
            .expect("agents.maxTopLevelAgents missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "agents");
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(1.0),
                max: None
            }
        ));
        assert_eq!(def.default_value, Some(json!(20.0)));
        assert_eq!(intent_core::config::DEFAULT_MAX_TOP_LEVEL_AGENTS, 20);
        assert_eq!(
            SettingsFile::default().agents.max_top_level_agents,
            intent_core::config::DEFAULT_MAX_TOP_LEVEL_AGENTS,
        );
        assert!(KNOWN_PATHS.contains(&"agents.maxTopLevelAgents"));
        def.validate(&json!(1))
            .expect("the minimum itself is legal");
        def.validate(&json!(0))
            .expect_err("0 must be rejected — there is no unlimited value");
    }

    #[test]
    fn max_sub_agents_catalog_entry_is_toml_backed() {
        let def = find_definition("agents.maxSubAgents")
            .expect("agents.maxSubAgents missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "agents");
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(1.0),
                max: None
            }
        ));
        assert_eq!(def.default_value, Some(json!(50.0)));
        assert_eq!(intent_core::config::DEFAULT_MAX_SUB_AGENTS, 50);
        assert_eq!(
            SettingsFile::default().agents.max_sub_agents,
            intent_core::config::DEFAULT_MAX_SUB_AGENTS,
        );
        assert!(KNOWN_PATHS.contains(&"agents.maxSubAgents"));
        def.validate(&json!(1))
            .expect("the minimum itself is legal");
        def.validate(&json!(0))
            .expect_err("0 must be rejected — there is no unlimited value");

        let mut settings = SettingsFile::default();
        assert_eq!(max_sub_agents(&settings), 50);
        settings.agents.max_sub_agents = 12;
        assert_eq!(max_sub_agents(&settings), 12);
    }

    #[test]
    fn max_delegation_depth_catalog_entry_is_toml_backed() {
        let def = find_definition("agents.maxDelegationDepth")
            .expect("agents.maxDelegationDepth missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "agents");
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(0.0),
                max: Some(10.0)
            }
        ));
        assert_eq!(def.default_value, Some(json!(2.0)));
        assert_eq!(intent_core::config::DEFAULT_MAX_DELEGATION_DEPTH, 2);
        assert_eq!(
            SettingsFile::default().agents.max_delegation_depth,
            intent_core::config::DEFAULT_MAX_DELEGATION_DEPTH,
        );
        assert!(KNOWN_PATHS.contains(&"agents.maxDelegationDepth"));
        def.validate(&json!(0)).expect("0 disables delegation");
        def.validate(&json!(10)).expect("max bound is legal");
        def.validate(&json!(-1))
            .expect_err("negative depth must be rejected");
        def.validate(&json!(11))
            .expect_err("depth above limit must be rejected");

        let mut settings = SettingsFile::default();
        assert_eq!(max_delegation_depth(&settings), 2);
        settings.agents.max_delegation_depth = 0;
        assert_eq!(max_delegation_depth(&settings), 0);
        settings.agents.max_delegation_depth = 5;
        assert_eq!(max_delegation_depth(&settings), 5);
    }

    /// `agents.reportToParentDebounceSeconds` is a TOML-backed number
    /// (minimum 0 = disabled/immediate wake, no maximum, default 30)
    /// registered in `KNOWN_PATHS`, and its catalog default matches the
    /// schema default so the FE never shows a default the daemon does not
    /// use.
    #[test]
    fn report_to_parent_debounce_catalog_entry_is_toml_backed() {
        let def = find_definition("agents.reportToParentDebounceSeconds")
            .expect("agents.reportToParentDebounceSeconds missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "agents");
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(0.0),
                max: None
            }
        ));
        assert_eq!(def.default_value, Some(json!(30.0)));
        assert_eq!(
            intent_core::config::DEFAULT_REPORT_TO_PARENT_DEBOUNCE_SECONDS,
            30
        );
        assert_eq!(
            SettingsFile::default()
                .agents
                .report_to_parent_debounce_seconds,
            intent_core::config::DEFAULT_REPORT_TO_PARENT_DEBOUNCE_SECONDS,
        );
        assert!(KNOWN_PATHS.contains(&"agents.reportToParentDebounceSeconds"));
        def.validate(&json!(0))
            .expect("0 is legal — it disables the debounce");

        let mut settings = SettingsFile::default();
        assert_eq!(
            report_to_parent_debounce_seconds(&settings),
            intent_core::config::DEFAULT_REPORT_TO_PARENT_DEBOUNCE_SECONDS
        );
        settings.agents.report_to_parent_debounce_seconds = 0;
        assert_eq!(
            report_to_parent_debounce_seconds(&settings),
            0,
            "0 must pass through — it means disabled, not \"fall back to default\""
        );
    }

    /// `agents.historyReplayToolContentChars` is a TOML-backed bounded number
    /// (500–100000, default 4000) in the `agents` category, registered in
    /// `KNOWN_PATHS`; its catalog default matches the schema default and its
    /// description states what the cap bounds (chars per `tool_use` input /
    /// `tool_result` output in the recovery replay). The live accessor passes
    /// the configured value through.
    #[test]
    fn history_replay_tool_content_chars_catalog_entry_is_toml_backed() {
        let def = find_definition("agents.historyReplayToolContentChars")
            .expect("agents.historyReplayToolContentChars missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "agents");
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(500.0),
                max: Some(100_000.0)
            }
        ));
        assert_eq!(def.default_value, Some(json!(4000.0)));
        assert_eq!(
            intent_core::config::DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS,
            4000
        );
        assert_eq!(
            SettingsFile::default()
                .agents
                .history_replay_tool_content_chars,
            intent_core::config::DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS,
        );
        assert!(KNOWN_PATHS.contains(&"agents.historyReplayToolContentChars"));
        for needle in ["tool_use input", "tool_result output", "recovery replay"] {
            assert!(
                def.description.contains(needle),
                "description must state what the cap bounds ({needle}): {}",
                def.description
            );
        }
        def.validate(&json!(500)).expect("the lower bound is legal");
        def.validate(&json!(100_000))
            .expect("the upper bound is legal");
        assert!(def.validate(&json!(0)).is_err(), "no 0 escape hatch");
        assert!(def.validate(&json!(499)).is_err());
        assert!(def.validate(&json!(100_001)).is_err());

        let mut settings = SettingsFile::default();
        assert_eq!(history_replay_tool_content_chars(&settings), 4000);
        settings.agents.history_replay_tool_content_chars = 12_000;
        assert_eq!(history_replay_tool_content_chars(&settings), 12_000);
    }

    /// `agents.toolPayloadRetentionDays` is a TOML-backed bounded number
    /// (0 = keep forever, max 3650, default 0) in the `agents` category,
    /// registered in `KNOWN_PATHS`; its description states that the sweep
    /// shrinks stored payloads older than N days to the replay preview and
    /// that 0 disables it. The live accessor maps 0 to `None`.
    /// `scripts.outputRetentionHours` and `scripts.outputMaxBytesPerRun` are
    /// catalog entries in `KNOWN_PATHS` with the `intent_core` bounds and
    /// defaults, so `settings.get` / `settings.update` accept them.
    #[tokio::test]
    #[expect(clippy::float_cmp, clippy::cast_precision_loss)]
    async fn script_output_settings_are_in_catalog_and_round_trip() {
        use intent_core::config::{
            DEFAULT_SCRIPT_OUTPUT_MAX_BYTES_PER_RUN, DEFAULT_SCRIPT_OUTPUT_RETENTION_HOURS,
            SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MAX, SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MIN,
            SCRIPT_OUTPUT_RETENTION_HOURS_MAX,
        };
        let bounds = [
            (
                "scripts.outputRetentionHours",
                0.0,
                f64::from(SCRIPT_OUTPUT_RETENTION_HOURS_MAX),
                f64::from(DEFAULT_SCRIPT_OUTPUT_RETENTION_HOURS),
            ),
            (
                "scripts.outputMaxBytesPerRun",
                SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MIN as f64,
                SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MAX as f64,
                DEFAULT_SCRIPT_OUTPUT_MAX_BYTES_PER_RUN as f64,
            ),
        ];
        for (path, min, max, default) in bounds {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert_eq!(def.category, "scripts");
            assert!(!def.sensitive && !def.read_only);
            assert!(
                matches!(def.ty, SettingType::Number { min: Some(lo), max: Some(hi) } if lo == min && hi == max),
                "{path}: {:?}",
                def.ty
            );
            assert_eq!(def.default_value, Some(json!(default)));
            assert!(KNOWN_PATHS.contains(&path), "{path} not in KNOWN_PATHS");
            assert!(def.validate(&json!(max + 1.0)).is_err());
        }

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-scripts-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-scripts-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));
        let mut notices = registry.subscribe();

        let got = svc.get("scripts.outputRetentionHours").await.expect("get");
        assert_eq!(got["value"], json!(168.0));
        assert_eq!(got["origin"], json!("default"));
        svc.update(&json!([
            { "path": "scripts.outputRetentionHours", "value": 0 },
            { "path": "scripts.outputMaxBytesPerRun", "value": 1_048_576 },
        ]))
        .await
        .expect("update");
        assert!(notices.has_changed().expect("registry alive"));
        let changed = notices.borrow_and_update().changed.clone();
        for path in [
            "scripts.outputRetentionHours",
            "scripts.outputMaxBytesPerRun",
        ] {
            assert!(changed.contains(path), "{path} notice: {changed:?}");
        }
        let live = registry.snapshot().effective.clone();
        assert_eq!(intent_core::config::script_output_retention_hours(&live), 0);
        assert_eq!(
            intent_core::config::script_output_max_bytes_per_run(&live),
            1_048_576
        );
        let got = svc.get("scripts.outputMaxBytesPerRun").await.expect("get");
        assert_eq!(got["value"], json!(1_048_576.0));
        assert_eq!(got["origin"], json!("file"));
        let err = svc
            .update(&json!([{ "path": "scripts.outputMaxBytesPerRun", "value": 0 }]))
            .await
            .expect_err("0 is below the cap minimum");
        assert!(matches!(err, Error::InvalidParams(_)), "{err:?}");

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    #[test]
    fn tool_payload_retention_days_catalog_entry_is_toml_backed() {
        let def = find_definition("agents.toolPayloadRetentionDays")
            .expect("agents.toolPayloadRetentionDays missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "agents");
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(0.0),
                max: Some(3650.0)
            }
        ));
        assert_eq!(def.default_value, Some(json!(0.0)));
        assert_eq!(intent_core::config::DEFAULT_TOOL_PAYLOAD_RETENTION_DAYS, 0);
        assert_eq!(
            SettingsFile::default().agents.tool_payload_retention_days,
            intent_core::config::DEFAULT_TOOL_PAYLOAD_RETENTION_DAYS,
        );
        assert!(KNOWN_PATHS.contains(&"agents.toolPayloadRetentionDays"));
        for needle in ["older than", "replay preview", "0 disables"] {
            assert!(
                def.description.contains(needle),
                "description must state the retention semantics ({needle}): {}",
                def.description
            );
        }
        def.validate(&json!(0))
            .expect("0 is legal — it keeps full bodies forever");
        def.validate(&json!(3650))
            .expect("the upper bound is legal");
        assert!(def.validate(&json!(3651)).is_err());
        assert!(def.validate(&json!(-1)).is_err());

        let mut settings = SettingsFile::default();
        assert_eq!(
            tool_payload_retention_days(&settings),
            None,
            "0 must resolve to None — the sweep is disabled"
        );
        settings.agents.tool_payload_retention_days = 30;
        assert_eq!(tool_payload_retention_days(&settings), Some(30));
    }

    /// Both retention knobs round-trip through the registry-wired service
    /// exactly like `workspaceApi.maxOutputChars`: defaults read with
    /// `default` origin, updates persist to config.toml (`file` origin, never
    /// `SQLite`) and are visible on the live snapshot, out-of-range values
    /// reject with `-32602` and leave the prior value untouched, and reset
    /// restores the defaults.
    #[tokio::test]
    async fn tool_payload_retention_settings_round_trip_via_registry() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-retention-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-retention-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        let got = svc
            .get("agents.historyReplayToolContentChars")
            .await
            .expect("get");
        assert_eq!(got["value"], json!(4000.0));
        assert_eq!(got["origin"], json!("default"));
        let got = svc
            .get("agents.toolPayloadRetentionDays")
            .await
            .expect("get");
        assert_eq!(got["value"], json!(0.0));
        assert_eq!(got["origin"], json!("default"));

        svc.update(&json!([
            { "path": "agents.historyReplayToolContentChars", "value": 8000 },
            { "path": "agents.toolPayloadRetentionDays", "value": 30 },
        ]))
        .await
        .expect("update");
        let got = svc
            .get("agents.historyReplayToolContentChars")
            .await
            .expect("get");
        assert_eq!(got["value"], json!(8000.0));
        assert_eq!(got["origin"], json!("file"));
        let got = svc
            .get("agents.toolPayloadRetentionDays")
            .await
            .expect("get");
        assert_eq!(got["value"], json!(30.0));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("historyReplayToolContentChars"), "{text}");
        assert!(text.contains("toolPayloadRetentionDays"), "{text}");
        for path in [
            "agents.historyReplayToolContentChars",
            "agents.toolPayloadRetentionDays",
        ] {
            assert_eq!(
                store.get_setting(path).await.expect("read settings table"),
                None,
                "TOML-backed keys must never write a SQLite settings row"
            );
        }
        // The live snapshot every accessor reads sees the update immediately.
        let live = registry.snapshot().effective.clone();
        assert_eq!(history_replay_tool_content_chars(&live), 8000);
        assert_eq!(tool_payload_retention_days(&live), Some(30));

        // Out-of-range values reject via the typed schema (-32602) and the
        // prior values are untouched.
        for (path, value) in [
            ("agents.historyReplayToolContentChars", 499),
            ("agents.historyReplayToolContentChars", 100_001),
            ("agents.toolPayloadRetentionDays", 3651),
        ] {
            let err = svc
                .update(&json!([{ "path": path, "value": value }]))
                .await
                .expect_err("out-of-range value must reject");
            assert!(
                matches!(err, Error::InvalidParams(ref msg) if msg.contains(path)),
                "expected InvalidParams naming {path}, got {err:?}"
            );
        }
        let got = svc
            .get("agents.historyReplayToolContentChars")
            .await
            .expect("get");
        assert_eq!(got["value"], json!(8000.0));
        let got = svc
            .get("agents.toolPayloadRetentionDays")
            .await
            .expect("get");
        assert_eq!(got["value"], json!(30.0));
        let live = registry.snapshot().effective.clone();
        assert_eq!(history_replay_tool_content_chars(&live), 8000);
        assert_eq!(tool_payload_retention_days(&live), Some(30));

        // 0 (keep forever) is accepted for the retention window.
        svc.update(&json!([{ "path": "agents.toolPayloadRetentionDays", "value": 0 }]))
            .await
            .expect("0 = keep forever must be accepted");
        assert_eq!(
            tool_payload_retention_days(&registry.snapshot().effective),
            None
        );

        let reset = svc
            .reset("agents.historyReplayToolContentChars")
            .await
            .expect("reset");
        assert_eq!(reset["value"], json!(4000.0));
        let reset = svc
            .reset("agents.toolPayloadRetentionDays")
            .await
            .expect("reset");
        assert_eq!(reset["value"], json!(0.0));
        let got = svc
            .get("agents.historyReplayToolContentChars")
            .await
            .expect("get");
        assert_eq!(got["origin"], json!("default"));

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// The resume-cost keys (intent-hq/intent#10787) are TOML-backed under
    /// `[agents]` with the documented defaults; updates land in config.toml
    /// and on the live snapshot the auto-compaction scheduler reads, and an
    /// out-of-range threshold rejects with `-32602`.
    #[tokio::test]
    async fn resume_cost_settings_round_trip_via_registry() {
        let dir = crate::test_support::test_tempdir("settings-resume-cost-");
        let store = Store::open(&dir.path().join("intentd.db"))
            .await
            .expect("open store");
        let config_path = dir.path().join("config.toml");
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        for (path, value) in [
            ("agents.resumePromptEnabled", json!(false)),
            ("agents.resumePromptThresholdTokens", json!(200_000.0)),
            ("agents.autoCompactEnabled", json!(false)),
            ("agents.autoCompactThresholdTokens", json!(200_000.0)),
        ] {
            let def = find_definition(path).expect("catalog entry");
            assert_eq!(def.category, "agents", "{path}");
            assert!(KNOWN_PATHS.contains(&path), "{path}");
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["value"], value, "{path}");
            assert_eq!(got["origin"], json!("default"), "{path}");
        }
        assert_eq!(auto_compact_threshold(&registry.snapshot().effective), None);

        svc.update(&json!([
            { "path": "agents.autoCompactEnabled", "value": true },
            { "path": "agents.autoCompactThresholdTokens", "value": 50_000 },
        ]))
        .await
        .expect("update");
        assert_eq!(
            auto_compact_threshold(&registry.snapshot().effective),
            Some(50_000)
        );
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("autoCompactEnabled = true"), "{text}");
        assert_eq!(
            store
                .get_setting("agents.autoCompactEnabled")
                .await
                .expect("read settings table"),
            None,
            "TOML-backed keys never write a SQLite settings row"
        );

        for (path, value) in [
            ("agents.autoCompactThresholdTokens", 9_999),
            ("agents.resumePromptThresholdTokens", 10_000_001),
        ] {
            let err = svc
                .update(&json!([{ "path": path, "value": value }]))
                .await
                .expect_err("out-of-range value must reject");
            assert!(
                matches!(err, Error::InvalidParams(ref msg) if msg.contains(path)),
                "expected InvalidParams naming {path}, got {err:?}"
            );
        }
        assert_eq!(
            auto_compact_threshold(&registry.snapshot().effective),
            Some(50_000)
        );
    }

    /// `workspace.purgeArchivedAfterDays` (PROTOCOL §5.12) is a TOML-backed
    /// optional positive integer: absent (`null`) means off and has no
    /// implicit default; zero, negative and non-integer values reject.
    #[test]
    fn purge_catalog_entry_is_an_optional_positive_integer() {
        let def = find_definition(PURGE_ARCHIVED_AFTER_DAYS_PATH)
            .expect("workspace.purgeArchivedAfterDays missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "workspace");
        assert!(matches!(def.ty, SettingType::Number { min: Some(1.0), .. }));
        assert_eq!(def.default_value, None, "absent = off; no implicit value");
        assert!(KNOWN_PATHS.contains(&PURGE_ARCHIVED_AFTER_DAYS_PATH));
        def.validate(&json!(7)).expect("7 days is legal");
        def.validate(&json!(1)).expect("1 day is legal");
        def.validate(&json!(7.0))
            .expect("a whole float is an integer");
        def.validate(&Value::Null).expect("null turns it off");
        for bad in [json!(0), json!(-1), json!(1.5), json!("7"), json!(true)] {
            assert!(def.validate(&bad).is_err(), "{bad} must reject");
        }
        assert!(def.definition_json().get("defaultValue").is_none());

        let mut settings = SettingsFile::default();
        assert_eq!(purge_archived_after_days(&settings), None);
        settings.workspace.purge_archived_after_days = Some(7);
        assert_eq!(purge_archived_after_days(&settings), Some(7));
        // A hand-edited 0 in config.toml reads as off, never "purge now".
        settings.workspace.purge_archived_after_days = Some(0);
        assert_eq!(purge_archived_after_days(&settings), None);
    }

    /// The legacy `autoRetireArchivedAfterDays` has no catalog entry (older
    /// clients hide their toggle) but still drives the purge sweep while
    /// the new key is unset; the new key always wins.
    #[test]
    fn legacy_auto_retire_key_is_uncataloged_but_still_honored() {
        assert!(find_definition(DEPRECATED_AUTO_RETIRE_PATH).is_none());
        assert!(KNOWN_PATHS.contains(&DEPRECATED_AUTO_RETIRE_PATH));
        let mut settings = SettingsFile::default();
        settings.workspace.auto_retire_archived_after_days = Some(5);
        assert_eq!(purge_archived_after_days(&settings), Some(5));
        settings.workspace.purge_archived_after_days = Some(9);
        assert_eq!(purge_archived_after_days(&settings), Some(9));
    }

    /// `workspace.autoArchiveIdleAfterDays` (PROTOCOL §5.12) is a whole
    /// number of days with default `0` (off).
    #[test]
    fn auto_archive_catalog_entry_defaults_to_off_and_allows_zero() {
        let def = find_definition(AUTO_ARCHIVE_IDLE_AFTER_DAYS_PATH)
            .expect("workspace.autoArchiveIdleAfterDays missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "workspace");
        assert!(matches!(def.ty, SettingType::Number { min: Some(0.0), .. }));
        assert_eq!(def.default_value, Some(json!(0.0)));
        assert!(KNOWN_PATHS.contains(&AUTO_ARCHIVE_IDLE_AFTER_DAYS_PATH));
        for ok in [json!(0), json!(1), json!(7), json!(30.0)] {
            def.validate(&ok)
                .unwrap_or_else(|e| panic!("{ok} must pass: {e}"));
        }
        for bad in [json!(-1), json!(1.5), json!("7"), json!(true), Value::Null] {
            assert!(def.validate(&bad).is_err(), "{bad} must reject");
        }

        let mut settings = SettingsFile::default();
        assert_eq!(
            auto_archive_idle_after_days(&settings),
            None,
            "off by default"
        );
        settings.workspace.auto_archive_idle_after_days = 7;
        assert_eq!(auto_archive_idle_after_days(&settings), Some(7));
        settings.workspace.auto_archive_idle_after_days = 0;
        assert_eq!(auto_archive_idle_after_days(&settings), None);
        settings.workspace.auto_archive_idle_after_days = 14;
        assert_eq!(auto_archive_idle_after_days(&settings), Some(14));
    }

    fn temp_settings_service_paths(tag: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let id = uuid::Uuid::new_v4();
        (
            std::env::temp_dir().join(format!("intentd-settings-{tag}-{id}.db")),
            std::env::temp_dir().join(format!("intentd-settings-{tag}-{id}.toml")),
        )
    }

    fn remove_temp_settings_files(db: &std::path::Path, config: &std::path::Path) {
        let _ = std::fs::remove_file(config);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                db.display()
            )));
        }
    }

    /// The purge setting round-trips through the registry-wired service:
    /// absent reads `null` with `default` origin, `settings.update` persists
    /// to config.toml, invalid values reject with `-32602` naming the key and
    /// keep the prior value, `null` turns it off by removing the key, and
    /// `settings.reset` removes it too.
    #[tokio::test]
    async fn purge_setting_round_trips_via_registry() {
        let (tmp, config_path) = temp_settings_service_paths("purge");
        let store = Store::open(&tmp).await.expect("open store");
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));
        let path = PURGE_ARCHIVED_AFTER_DAYS_PATH;

        let got = svc.get(path).await.expect("get");
        assert_eq!(got["value"], Value::Null);
        assert_eq!(got["origin"], json!("default"));

        svc.update(&json!([{ "path": path, "value": 7 }]))
            .await
            .expect("update");
        let got = svc.get(path).await.expect("get");
        assert_eq!(got["value"], json!(7.0));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("purgeArchivedAfterDays = 7"), "{text}");
        assert_eq!(
            purge_archived_after_days(&registry.snapshot().effective),
            Some(7)
        );

        for value in [json!(0), json!(-3), json!(2.5)] {
            let err = svc
                .update(&json!([{ "path": path, "value": value }]))
                .await
                .expect_err("invalid value must reject");
            assert!(
                matches!(err, Error::InvalidParams(ref msg) if msg.contains(path)),
                "expected InvalidParams naming {path} for {value}, got {err:?}"
            );
        }
        assert_eq!(
            purge_archived_after_days(&registry.snapshot().effective),
            Some(7)
        );

        svc.update(&json!([{ "path": path, "value": null }]))
            .await
            .expect("null turns purge off");
        assert_eq!(
            purge_archived_after_days(&registry.snapshot().effective),
            None
        );
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(
            !text
                .lines()
                .any(|l| l.trim_start().starts_with("purgeArchivedAfterDays")),
            "{text}"
        );

        svc.update(&json!([{ "path": path, "value": 30 }]))
            .await
            .expect("update");
        let reset = svc.reset(path).await.expect("reset");
        assert_eq!(reset["value"], Value::Null);
        assert_eq!(reset["origin"], json!("default"));
        assert_eq!(
            purge_archived_after_days(&registry.snapshot().effective),
            None
        );

        // An old client still writing the legacy key is tolerated and ignored.
        svc.update(&json!([{ "path": DEPRECATED_AUTO_RETIRE_PATH, "value": 3 }]))
            .await
            .expect("legacy write is ignored, not rejected");
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!text.contains("autoRetireArchivedAfterDays"), "{text}");

        remove_temp_settings_files(&tmp, &config_path);
    }

    /// The auto-archive setting round-trips: absent reads `0` (off) with
    /// `default` origin, a positive window persists and turns it on, `0`
    /// persists and turns it off, negatives and fractions reject, and
    /// `settings.reset` returns to off.
    #[tokio::test]
    async fn auto_archive_setting_round_trips_via_registry() {
        let (tmp, config_path) = temp_settings_service_paths("autoarchive");
        let store = Store::open(&tmp).await.expect("open store");
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));
        let path = AUTO_ARCHIVE_IDLE_AFTER_DAYS_PATH;

        let got = svc.get(path).await.expect("get");
        assert_eq!(got["value"], json!(0.0));
        assert_eq!(got["origin"], json!("default"));
        assert_eq!(
            auto_archive_idle_after_days(&registry.snapshot().effective),
            None,
            "off by default"
        );

        svc.update(&json!([{ "path": path, "value": 7 }]))
            .await
            .expect("7 turns auto-archive on");
        assert_eq!(
            auto_archive_idle_after_days(&registry.snapshot().effective),
            Some(7)
        );
        svc.update(&json!([{ "path": path, "value": 0 }]))
            .await
            .expect("0 turns auto-archive off");
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("autoArchiveIdleAfterDays = 0"), "{text}");
        assert_eq!(
            auto_archive_idle_after_days(&registry.snapshot().effective),
            None
        );

        for value in [json!(-1), json!(2.5), Value::Null] {
            let err = svc
                .update(&json!([{ "path": path, "value": value }]))
                .await
                .expect_err("invalid value must reject");
            assert!(
                matches!(err, Error::InvalidParams(ref msg) if msg.contains(path)),
                "expected InvalidParams naming {path} for {value}, got {err:?}"
            );
        }

        svc.update(&json!([{ "path": path, "value": 14 }]))
            .await
            .expect("update");
        assert_eq!(
            auto_archive_idle_after_days(&registry.snapshot().effective),
            Some(14)
        );
        let reset = svc.reset(path).await.expect("reset");
        assert_eq!(reset["origin"], json!("default"));
        assert_eq!(
            auto_archive_idle_after_days(&registry.snapshot().effective),
            None
        );

        remove_temp_settings_files(&tmp, &config_path);
    }

    /// The boot migration renames the legacy key: carried over when only it
    /// is set, dropped when the new key is already set, and a file without
    /// it is never rewritten. Comments survive the rewrite.
    #[test]
    fn migrate_auto_retire_setting_renames_the_legacy_key() {
        let cases: [(&str, Option<u32>); 3] = [
            (
                "# keep me\n[workspace]\nautoRetireArchivedAfterDays = 5\n",
                Some(5),
            ),
            (
                "[workspace]\nautoRetireArchivedAfterDays = 5\npurgeArchivedAfterDays = 9\n",
                Some(9),
            ),
            ("[workspace]\npurgeArchivedAfterDays = 4\n", Some(4)),
        ];
        for (text, expected) in cases {
            let (_db, config_path) = temp_settings_service_paths("migrate-retire");
            std::fs::write(&config_path, text).expect("write config");
            let before = std::fs::metadata(&config_path)
                .and_then(|m| m.modified())
                .ok();
            let registry = SettingsRegistry::load(&config_path).expect("load registry");
            migrate_auto_retire_setting(&registry);
            let after = std::fs::read_to_string(&config_path).expect("read config");
            assert!(!after.contains("autoRetireArchivedAfterDays"), "{after}");
            assert_eq!(
                registry
                    .snapshot()
                    .effective
                    .workspace
                    .purge_archived_after_days,
                expected,
                "{text}"
            );
            assert_eq!(
                purge_archived_after_days(&registry.snapshot().effective),
                expected
            );
            if text.starts_with("# keep me") {
                assert!(after.contains("# keep me"), "{after}");
                assert!(after.contains("purgeArchivedAfterDays = 5"), "{after}");
            }
            if !text.contains("autoRetireArchivedAfterDays") {
                assert_eq!(after, text, "a file without the legacy key is untouched");
                let unchanged = std::fs::metadata(&config_path)
                    .and_then(|m| m.modified())
                    .ok();
                assert_eq!(before, unchanged);
            }
            // Idempotent: a second boot does nothing.
            migrate_auto_retire_setting(&registry);
            assert_eq!(std::fs::read_to_string(&config_path).unwrap(), after);
            let _ = std::fs::remove_file(&config_path);
        }
    }

    /// `server.maxOutstandingRpcs` is a non-secret TOML-backed bounded number
    /// (0 = unlimited, max 100k, default 256) registered in `KNOWN_PATHS`, and
    /// its description states the restart requirement (the limiter is built
    /// once in the composition root).
    #[test]
    fn max_outstanding_rpcs_catalog_entry_is_toml_backed() {
        let def = find_definition("server.maxOutstandingRpcs")
            .expect("server.maxOutstandingRpcs missing from catalog");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "server");
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(0.0),
                max: Some(100_000.0)
            }
        ));
        assert_eq!(def.default_value, Some(json!(256.0)));
        assert!(
            def.description.contains("daemon restart"),
            "description must state the restart requirement: {}",
            def.description
        );
        assert!(KNOWN_PATHS.contains(&"server.maxOutstandingRpcs"));
    }

    /// `workspaceApi.*` are non-secret TOML-backed catalog entries:
    /// `maxOutputChars` is a bounded number (0 = unlimited, max 10M, default
    /// 25k) and `toonOutput` a boolean defaulting to `true`.
    #[test]
    fn workspace_api_catalog_entries_are_toml_backed() {
        let def = find_definition("workspaceApi.maxOutputChars")
            .expect("workspaceApi.maxOutputChars missing");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "workspaceApi");
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(0.0),
                max: Some(10_000_000.0)
            }
        ));
        assert_eq!(def.default_value, Some(json!(25_000.0)));
        assert!(KNOWN_PATHS.contains(&"workspaceApi.maxOutputChars"));

        let def =
            find_definition("workspaceApi.toonOutput").expect("workspaceApi.toonOutput missing");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "workspaceApi");
        assert!(matches!(def.ty, SettingType::Boolean));
        assert_eq!(def.default_value, Some(json!(true)));
        assert!(KNOWN_PATHS.contains(&"workspaceApi.toonOutput"));
    }

    /// `workspaceApi.*` round-trip through the registry-wired service:
    /// defaults read with `default` origin, updates persist to config.toml
    /// (`file` origin, never `SQLite`), the sub-1000 non-zero value for
    /// `maxOutputChars` rejects with `-32602` via the typed schema, `0`
    /// (unlimited) is accepted, and reset restores the defaults.
    #[tokio::test]
    async fn workspace_api_settings_round_trip_via_registry() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-wsapi-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-wsapi-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // Defaults with `default` origin.
        let got = svc.get("workspaceApi.maxOutputChars").await.expect("get");
        assert_eq!(got["value"], json!(25_000.0));
        assert_eq!(got["origin"], json!("default"));
        let got = svc.get("workspaceApi.toonOutput").await.expect("get");
        assert_eq!(got["value"], json!(true));
        assert_eq!(got["origin"], json!("default"));

        // Updates persist to config.toml with `file` origin, never SQLite.
        svc.update(&json!([
            { "path": "workspaceApi.maxOutputChars", "value": 250_000 },
            { "path": "workspaceApi.toonOutput", "value": false },
        ]))
        .await
        .expect("update");
        let got = svc.get("workspaceApi.maxOutputChars").await.expect("get");
        assert_eq!(got["value"], json!(250_000.0));
        assert_eq!(got["origin"], json!("file"));
        let got = svc.get("workspaceApi.toonOutput").await.expect("get");
        assert_eq!(got["value"], json!(false));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("maxOutputChars"), "{text}");
        assert!(text.contains("toonOutput"), "{text}");
        for path in ["workspaceApi.maxOutputChars", "workspaceApi.toonOutput"] {
            assert_eq!(
                store.get_setting(path).await.expect("read settings table"),
                None,
                "TOML-backed keys must never write a SQLite settings row"
            );
        }

        // Non-zero values below 1000 reject via the typed schema (-32602).
        let err = svc
            .update(&json!([{ "path": "workspaceApi.maxOutputChars", "value": 500 }]))
            .await
            .expect_err("sub-1000 non-zero value must reject");
        assert!(
            matches!(err, Error::InvalidParams(ref msg) if msg.contains("workspaceApi.maxOutputChars")),
            "expected InvalidParams naming the key, got {err:?}"
        );
        // …and the prior value is untouched.
        let got = svc.get("workspaceApi.maxOutputChars").await.expect("get");
        assert_eq!(got["value"], json!(250_000.0));

        // 0 (unlimited) is accepted.
        svc.update(&json!([{ "path": "workspaceApi.maxOutputChars", "value": 0 }]))
            .await
            .expect("0 = unlimited must be accepted");
        let got = svc.get("workspaceApi.maxOutputChars").await.expect("get");
        assert_eq!(got["value"], json!(0.0));

        // Reset restores the defaults and strips the keys from the file.
        let reset = svc
            .reset("workspaceApi.maxOutputChars")
            .await
            .expect("reset");
        assert_eq!(reset["value"], json!(25_000.0));
        let reset = svc.reset("workspaceApi.toonOutput").await.expect("reset");
        assert_eq!(reset["value"], json!(true));
        let got = svc.get("workspaceApi.maxOutputChars").await.expect("get");
        assert_eq!(got["origin"], json!("default"));

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    #[test]
    fn agents_flush_queued_messages_is_not_supported() {
        assert!(find_definition("agents.flushQueuedMessages").is_none());
        assert!(!KNOWN_PATHS.contains(&"agents.flushQueuedMessages"));
    }

    /// `agents.resumeInterruptedOnStart` is a TOML-backed enum (`auto` / `on`
    /// / `off`) defaulting to `auto`: the catalog entry and wire round-trip
    /// through the registry-wired service (default origin → file override →
    /// reset).
    #[tokio::test]
    async fn agents_resume_interrupted_on_start_round_trip_via_registry() {
        let def = find_definition("agents.resumeInterruptedOnStart")
            .expect("agents.resumeInterruptedOnStart missing");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "agents");
        assert!(matches!(def.ty, SettingType::Enum(values) if values == ["auto", "on", "off"]));
        assert_eq!(def.default_value, Some(json!("auto")));
        assert!(KNOWN_PATHS.contains(&"agents.resumeInterruptedOnStart"));

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-resume-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-resume-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // Default with `default` origin.
        let got = svc
            .get("agents.resumeInterruptedOnStart")
            .await
            .expect("get");
        assert_eq!(got["value"], json!("auto"));
        assert_eq!(got["origin"], json!("default"));

        // Update persists to config.toml with `file` origin, never SQLite.
        svc.update(&json!([
            { "path": "agents.resumeInterruptedOnStart", "value": "on" },
        ]))
        .await
        .expect("update");
        let got = svc
            .get("agents.resumeInterruptedOnStart")
            .await
            .expect("get");
        assert_eq!(got["value"], json!("on"));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("resumeInterruptedOnStart"), "{text}");
        assert_eq!(
            store
                .get_setting("agents.resumeInterruptedOnStart")
                .await
                .expect("read settings table"),
            None,
            "TOML-backed keys must never write a SQLite settings row"
        );

        // Rejects an unknown enum value.
        let err = svc
            .update(&json!([
                { "path": "agents.resumeInterruptedOnStart", "value": "maybe" },
            ]))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("resumeInterruptedOnStart"),
            "{err}"
        );

        // Reset restores the default.
        let reset = svc
            .reset("agents.resumeInterruptedOnStart")
            .await
            .expect("reset");
        assert_eq!(reset["value"], json!("auto"));
        let got = svc
            .get("agents.resumeInterruptedOnStart")
            .await
            .expect("get");
        assert_eq!(got["origin"], json!("default"));

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// The `agentFeatures.*` toggles are TOML-backed booleans — all default
    /// `true`: each has a catalog entry in the `agentFeatures` category and
    /// a `KNOWN_PATHS` entry, and each round-trips through the registry-wired service
    /// (default origin → file override → reset).
    #[tokio::test]
    async fn agent_features_toggles_round_trip_via_registry() {
        let paths = [
            ("agentFeatures.backgroundHooks", true),
            ("agentFeatures.hostExec", true),
            ("agentFeatures.scripts", true),
            ("agentFeatures.terminalAccess", true),
            ("agentFeatures.browserAutomation", true),
            ("agentFeatures.desktopControl", true),
            ("agentFeatures.richChatBlocks", true),
            ("agentFeatures.structuredQuestions", true),
            ("agentFeatures.secretRequests", true),
            ("agentFeatures.attentionRequests", true),
            ("agentFeatures.stateSnapshot", true),
            ("agentFeatures.prMonitor", true),
            ("agentFeatures.taskGraph", true),
            ("agentFeatures.peerAgents", true),
            ("agentFeatures.mcpTools", true),
            ("agentFeatures.crossWorkspaceSearch", false),
        ];
        for (path, default) in paths {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert!(!def.sensitive, "{path} must be non-secret");
            assert!(!def.read_only, "{path} must not be read-only");
            assert_eq!(def.category, "agentFeatures");
            assert!(matches!(def.ty, SettingType::Boolean), "{path} boolean");
            assert_eq!(
                def.default_value,
                Some(json!(default)),
                "{path} default mismatch"
            );
            assert!(KNOWN_PATHS.contains(&path), "{path} must be TOML-backed");
        }

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-agentfeat-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-agentfeat-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        for (path, default) in paths {
            // Default with `default` origin.
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["value"], json!(default), "{path} default");
            assert_eq!(got["origin"], json!("default"), "{path} origin");

            // Update persists to config.toml with `file` origin, never SQLite.
            svc.update(&json!([{ "path": path, "value": !default }]))
                .await
                .expect("update");
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["value"], json!(!default), "{path} updated");
            assert_eq!(got["origin"], json!("file"), "{path} origin");
            let reloaded = SettingsRegistry::load(&config_path).expect("reload saved config");
            let reloaded_svc = SettingsService::new(&store, &secrets, Some(&reloaded));
            let persisted = reloaded_svc
                .get(path)
                .await
                .expect("get persisted override");
            assert_eq!(persisted["value"], json!(!default), "{path} persisted");
            assert_eq!(
                persisted["origin"],
                json!("file"),
                "{path} persisted origin"
            );
            assert_eq!(
                store.get_setting(path).await.expect("read settings table"),
                None,
                "TOML-backed {path} must never write a SQLite settings row"
            );

            // Reset restores the default.
            let reset = svc.reset(path).await.expect("reset");
            assert_eq!(reset["value"], json!(default), "{path} reset");
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["origin"], json!("default"), "{path} origin after reset");
        }

        // Mistyped values reject with -32602 semantics (InvalidParams).
        let err = svc
            .update(&json!([{ "path": "agentFeatures.hostExec", "value": "yes" }]))
            .await
            .expect_err("string value must reject");
        assert!(matches!(err, Error::InvalidParams(_)), "{err}");

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// Each `agentFeatures.*` toggle carries an approximate `tokenImpact`
    /// annotation (post-shrink numbers, intentd main b6c4fe53; peerAgents
    /// measured the same way on main d671bca9 — the condensed-description
    /// delta of the `ws.agent.retire` doc line, chars/4) serialized as the
    /// optional `tokenImpact` wire field; unannotated definitions omit the
    /// key entirely.
    #[test]
    fn agent_features_toggles_carry_token_impact_annotations() {
        let expected = [
            ("agentFeatures.backgroundHooks", "~620 tokens/session"),
            ("agentFeatures.hostExec", "~50 tokens/session"),
            ("agentFeatures.scripts", "~240 tokens/session"),
            ("agentFeatures.terminalAccess", "~50 tokens/session"),
            ("agentFeatures.browserAutomation", "~50 tokens/session"),
            ("agentFeatures.desktopControl", "~50 tokens/session"),
            ("agentFeatures.richChatBlocks", "~310 tokens/session"),
            ("agentFeatures.structuredQuestions", "~180 tokens/session"),
            ("agentFeatures.secretRequests", "~260 tokens/session"),
            ("agentFeatures.attentionRequests", "~340 tokens/session"),
            ("agentFeatures.stateSnapshot", "~50 tokens/turn"),
            ("agentFeatures.prMonitor", "~290 tokens/session"),
            (
                "agentFeatures.taskGraph",
                "~170 tokens/session + variable per completion wake",
            ),
            ("agentFeatures.peerAgents", "~80 tokens/session"),
            ("agentFeatures.crossWorkspaceSearch", "~100 tokens/session"),
        ];
        for (path, impact) in expected {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert_eq!(def.token_impact, Some(impact), "{path} token impact");
            assert_eq!(
                def.definition_json()["tokenImpact"],
                json!(impact),
                "{path} tokenImpact wire field"
            );
        }

        // Unannotated definitions omit the wire key entirely.
        let plain = find_definition("workspaceApi.toonOutput").expect("toonOutput missing");
        assert_eq!(plain.token_impact, None);
        assert!(
            !plain
                .definition_json()
                .as_object()
                .unwrap()
                .contains_key("tokenImpact"),
            "unannotated definition must omit tokenImpact"
        );
    }

    /// `[prMonitor]` exposes five TOML-backed numbers: `maxPerAgent`
    /// (default 5, floor 1, max 100), `debounceSeconds`
    /// (default 60, floor 10), `pollSeconds` (default 60, floor 10),
    /// `hourlyRequestBudget` (default 1500, floor 60, max 5000) and
    /// `quotaSharePercent` (default 50, floor 1, max 100) — the latter
    /// three are config-file keys the Settings UI does not surface. All
    /// round-trip through the registry-wired service and reject sub-floor
    /// values.
    #[tokio::test]
    async fn pr_monitor_intervals_round_trip_via_registry() {
        for (path, default, floor) in [
            ("prMonitor.maxPerAgent", 5.0, 1.0),
            ("prMonitor.debounceSeconds", 60.0, 10.0),
            ("prMonitor.pollSeconds", 60.0, 10.0),
            ("prMonitor.hourlyRequestBudget", 1500.0, 60.0),
            ("prMonitor.quotaSharePercent", 50.0, 1.0),
        ] {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert!(!def.sensitive, "{path} must be non-secret");
            assert!(!def.read_only, "{path} must not be read-only");
            assert_eq!(def.category, "prMonitor");
            let SettingType::Number { min, .. } = def.ty else {
                panic!("{path} must be a number setting");
            };
            assert!(
                min.is_some_and(|m| (m - floor).abs() < f64::EPSILON),
                "{path} floor must be {floor}, got {min:?}"
            );
            assert_eq!(def.default_value, Some(json!(default)), "{path} default");
            assert!(KNOWN_PATHS.contains(&path), "{path} must be TOML-backed");
        }
        assert!(
            matches!(
                find_definition("prMonitor.hourlyRequestBudget").unwrap().ty,
                SettingType::Number {
                    max: Some(5000.0),
                    ..
                }
            ),
            "hourlyRequestBudget caps at 5000"
        );
        assert!(
            matches!(
                find_definition("prMonitor.quotaSharePercent").unwrap().ty,
                SettingType::Number {
                    max: Some(100.0),
                    ..
                }
            ),
            "quotaSharePercent caps at 100"
        );
        assert!(matches!(
            find_definition("prMonitor.maxPerAgent").unwrap().ty,
            SettingType::Number {
                max: Some(100.0),
                ..
            }
        ));
        // The catalog range and the read-time clamp constants must agree.
        assert_eq!(
            intent_core::config::MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET,
            60
        );
        assert_eq!(
            intent_core::config::MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET,
            5000
        );
        assert_eq!(
            intent_core::config::DEFAULT_PR_MONITOR_HOURLY_REQUEST_BUDGET,
            1500
        );
        assert_eq!(intent_core::config::MIN_PR_MONITOR_QUOTA_SHARE_PERCENT, 1);
        assert_eq!(intent_core::config::MAX_PR_MONITOR_QUOTA_SHARE_PERCENT, 100);
        assert_eq!(
            intent_core::config::DEFAULT_PR_MONITOR_QUOTA_SHARE_PERCENT,
            50
        );

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-prmon-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-prmon-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        for invalid in [json!(0), json!(101), json!(1.5), json!(-1), json!("55")] {
            assert!(svc
                .update(&json!([{ "path": "prMonitor.maxPerAgent", "value": invalid }]))
                .await
                .is_err());
            assert_eq!(
                svc.get("prMonitor.maxPerAgent").await.unwrap()["value"],
                json!(5.0)
            );
        }

        for (path, default, updated, rejected) in [
            ("prMonitor.maxPerAgent", 5.0, 55, 0),
            ("prMonitor.debounceSeconds", 60.0, 120, 5),
            ("prMonitor.pollSeconds", 60.0, 120, 5),
            ("prMonitor.hourlyRequestBudget", 1500.0, 120, 5),
            ("prMonitor.quotaSharePercent", 50.0, 25, 0),
        ] {
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["value"], json!(default), "{path} default");
            assert_eq!(got["origin"], json!("default"), "{path} origin");

            svc.update(&json!([{ "path": path, "value": updated }]))
                .await
                .expect("update");
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["value"], json!(f64::from(updated)), "{path} updated");
            assert_eq!(got["origin"], json!("file"), "{path} origin");
            assert_eq!(
                store.get_setting(path).await.expect("read settings table"),
                None,
                "TOML-backed {path} must never write a SQLite settings row"
            );

            // Sub-floor values reject before anything is written.
            let err = svc
                .update(&json!([{ "path": path, "value": rejected }]))
                .await
                .expect_err("sub-floor value must reject");
            assert!(matches!(err, Error::InvalidParams(_)), "{err}");

            let reset = svc.reset(path).await.expect("reset");
            assert_eq!(reset["value"], json!(default), "{path} reset");
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["origin"], json!("default"), "{path} origin after reset");
        }

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// `[prCache]` exposes one TOML-backed number: `maxAgeSeconds` (default
    /// 60, floor 10, max 600), whose catalog range agrees with the read-time
    /// clamp constants.
    #[test]
    fn pr_cache_max_age_is_catalogued() {
        let path = "prCache.maxAgeSeconds";
        let def = find_definition(path).expect("prCache.maxAgeSeconds missing");
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "prCache");
        assert!(
            matches!(
                def.ty,
                SettingType::Number {
                    min: Some(10.0),
                    max: Some(600.0),
                    ..
                }
            ),
            "range is [10, 600]: {:?}",
            def.ty
        );
        assert_eq!(def.default_value, Some(json!(60.0)));
        assert!(KNOWN_PATHS.contains(&path), "must be TOML-backed");
        assert_eq!(intent_core::config::DEFAULT_PR_CACHE_MAX_AGE_SECONDS, 60);
        assert_eq!(intent_core::config::MIN_PR_CACHE_MAX_AGE_SECONDS, 10);
        assert_eq!(intent_core::config::MAX_PR_CACHE_MAX_AGE_SECONDS, 600);
    }

    /// Daemon-to-daemon remote agents: `remoteAgents.permission` (default
    /// `allowAll`) on the machine and `daemon.mode`. Both are TOML-backed,
    /// owner-editable and round-trip through the registry; no setting
    /// switches remote agents on or off.
    #[tokio::test]
    async fn remote_agents_settings_round_trip_via_registry() {
        for (path, category, default) in [
            ("remoteAgents.permission", "remoteAgents", json!("allowAll")),
            ("remoteAgents.allowHomes", "remoteAgents", json!(true)),
            ("remoteAgents.workDir", "remoteAgents", json!("")),
            (
                "remoteAgents.purgeIdleAfterDays",
                "remoteAgents",
                json!(7.0),
            ),
            ("daemon.mode", "daemon", json!("regular")),
        ] {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert!(!def.sensitive, "{path} must be non-secret");
            assert!(!def.read_only, "{path} must be editable");
            assert_eq!(def.category, category, "{path} category");
            assert_eq!(def.default_value, Some(default), "{path} default");
            assert!(KNOWN_PATHS.contains(&path), "{path} must be TOML-backed");
        }
        for retired in ["remoteAgents.enabled", "experimental.remoteAgents"] {
            assert!(find_definition(retired).is_none(), "{retired} is retired");
            assert!(!KNOWN_PATHS.contains(&retired), "{retired} is retired");
        }
        let SettingType::Enum(values) = find_definition("remoteAgents.permission").unwrap().ty
        else {
            panic!("remoteAgents.permission must be an enum");
        };
        assert_eq!(values, ["allowAll", "autoByRisk", "denyAll"]);
        let SettingType::Enum(values) = find_definition("daemon.mode").unwrap().ty else {
            panic!("daemon.mode must be an enum");
        };
        assert_eq!(values, ["regular", "node", "orchestrator"]);

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-remote-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-remote-{tag}.toml"));
        std::fs::write(&config_path, "[daemon]\nmode = \"node\"\n").expect("write node config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        let effective = registry.snapshot().effective.clone();
        assert_eq!(
            effective.remote_agents.permission,
            intent_core::settings_file::RemoteAgentPermission::AllowAll
        );
        assert_eq!(
            effective.daemon.mode,
            intent_core::settings_file::DaemonMode::Node
        );
        assert!(effective.remote_agents.allows_homes());

        // Allowed transition: node (runner) -> orchestrator.
        svc.update(&json!([
            { "path": "remoteAgents.permission", "value": "denyAll" },
            { "path": "remoteAgents.allowHomes", "value": false },
            { "path": "daemon.mode", "value": "orchestrator" },
        ]))
        .await
        .expect("update");
        assert!(!registry.snapshot().effective.remote_agents.allows_homes());
        let effective = registry.snapshot().effective.clone();
        assert_eq!(
            effective.remote_agents.permission,
            intent_core::settings_file::RemoteAgentPermission::DenyAll
        );
        assert_eq!(
            effective.daemon.mode,
            intent_core::settings_file::DaemonMode::Orchestrator
        );
        for path in ["remoteAgents.permission", "daemon.mode"] {
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["origin"], json!("file"), "{path} origin");
            assert_eq!(
                store.get_setting(path).await.expect("read settings table"),
                None,
                "TOML-backed {path} must never write a SQLite settings row"
            );
        }
        // Disallowed transition: orchestrator -> node (runner).
        let err = svc
            .update(&json!([{ "path": "daemon.mode", "value": "node" }]))
            .await
            .expect_err("orchestrator -> node must reject");
        assert!(matches!(err, Error::InvalidParams(_)), "{err}");
        assert!(err.to_string().contains("workspaces"), "{err}");

        // Allowed transition: orchestrator -> regular (host).
        svc.update(&json!([{ "path": "daemon.mode", "value": "regular" }]))
            .await
            .expect("orchestrator -> regular");
        assert_eq!(
            registry.snapshot().effective.daemon.mode,
            intent_core::settings_file::DaemonMode::Regular
        );

        // Disallowed transitions from regular (host): -> node and -> orchestrator.
        for (target, expected_reason) in [("node", "workspaces"), ("orchestrator", "in-flight")] {
            let err = svc
                .update(&json!([{ "path": "daemon.mode", "value": target }]))
                .await
                .expect_err("host downgrade must reject");
            assert!(matches!(err, Error::InvalidParams(_)), "{target}: {err}");
            assert!(err.to_string().contains(expected_reason), "{target}: {err}");
        }
        let err = svc
            .update(&json!([{ "path": "remoteAgents.permission", "value": "ask" }]))
            .await
            .expect_err("an unknown permission must reject");
        assert!(matches!(err, Error::InvalidParams(_)), "{err}");
        let reset = svc.reset("remoteAgents.permission").await.expect("reset");
        assert_eq!(reset["value"], json!("allowAll"));

        // `remoteAgents.workDir` validation: absolute paths accepted, relative
        // paths rejected, and overlap with `workspace.worktreesLocation` is
        // refused symmetrically in both directions.
        let dir = tempfile::tempdir().expect("tempdir");
        let ws_dir = dir.path().join("workspaces");
        let runner_dir = dir.path().join("runner");
        let nested_runner = ws_dir.join("runner");
        let nested_ws = runner_dir.join("ws");

        let rel_err = svc
            .update(&json!([{ "path": "remoteAgents.workDir", "value": "relative/runner" }]))
            .await
            .expect_err("relative workDir must fail");
        assert!(matches!(rel_err, Error::InvalidParams(_)), "{rel_err:?}");

        svc.update(&json!([
            { "path": "workspace.worktreesLocation", "value": ws_dir.to_string_lossy() },
            { "path": "remoteAgents.workDir", "value": runner_dir.to_string_lossy() },
        ]))
        .await
        .expect("disjoint sibling directories succeed");
        assert_eq!(
            remote_agents_work_dir(&registry.snapshot().effective),
            Some(runner_dir.to_string_lossy().as_ref())
        );

        for overlapping in [&ws_dir, &nested_runner, dir.path()] {
            let err = svc
                .update(&json!([{
                    "path": "remoteAgents.workDir",
                    "value": overlapping.to_string_lossy(),
                }]))
                .await
                .expect_err("overlapping remoteAgents.workDir must be rejected");
            assert!(
                matches!(err, Error::InvalidParams(_)) && err.to_string().contains("overlap"),
                "{err:?}"
            );
        }

        for overlapping in [&runner_dir, &nested_ws, dir.path()] {
            let err = svc
                .update(&json!([{
                    "path": "workspace.worktreesLocation",
                    "value": overlapping.to_string_lossy(),
                }]))
                .await
                .expect_err("overlapping workspace.worktreesLocation must be rejected");
            assert!(
                matches!(err, Error::InvalidParams(_)) && err.to_string().contains("overlap"),
                "{err:?}"
            );
        }

        svc.update(&json!([{ "path": "remoteAgents.workDir", "value": "" }]))
            .await
            .expect("clear workDir");
        assert_eq!(remote_agents_work_dir(&registry.snapshot().effective), None);
        assert_eq!(
            crate::resolve_runner_work_dir(&registry.snapshot(), Some(dir.path()))
                .expect("default under worktreesLocation/w resolves"),
            Some(ws_dir.join("w"))
        );
        assert_eq!(
            crate::try_runner_work_dir(&registry.snapshot(), Some(dir.path())),
            Some(ws_dir.join("w"))
        );

        // Explicitly setting `remoteAgents.workDir` to `<worktreesLocation>/w`
        // is still rejected by the explicit overlap guard.
        let explicit_w_err = svc
            .update(&json!([{
                "path": "remoteAgents.workDir",
                "value": ws_dir.join("w").to_string_lossy(),
            }]))
            .await
            .expect_err("explicit <worktreesLocation>/w must still be rejected");
        assert!(
            matches!(explicit_w_err, Error::InvalidParams(_))
                && explicit_w_err.to_string().contains("overlap"),
            "{explicit_w_err:?}"
        );

        // Clearing `workspace.worktreesLocation` too falls back to `<home>/.intentd/w`.
        svc.update(&json!([{ "path": "workspace.worktreesLocation", "value": "" }]))
            .await
            .expect("clear worktreesLocation");
        assert_eq!(
            crate::resolve_runner_work_dir(&registry.snapshot(), Some(dir.path()))
                .expect("fallback to ~/.intentd/w resolves"),
            Some(dir.path().join(".intentd").join("w"))
        );
        svc.update(&json!([{
            "path": "workspace.worktreesLocation",
            "value": ws_dir.to_string_lossy(),
        }]))
        .await
        .expect("re-set worktreesLocation with unset workDir");
        assert_eq!(
            crate::resolve_runner_work_dir(&registry.snapshot(), Some(dir.path()))
                .expect("default back under worktreesLocation/w"),
            Some(ws_dir.join("w"))
        );

        // Live config reload rejects invalid or overlapping `remoteAgents.workDir`
        // and preserves last-good.
        let bad_rel_toml = "[remoteAgents]\nworkDir = \"relative/reload\"\n";
        assert!(
            registry.reload(bad_rel_toml).is_err(),
            "reload must reject relative workDir"
        );
        let overlap_toml = format!(
            "[workspace]\nworktreesLocation = \"{}\"\n[remoteAgents]\nworkDir = \"{}\"\n",
            ws_dir.display(),
            ws_dir.display()
        );
        assert!(
            registry.reload(&overlap_toml).is_err(),
            "reload must reject overlapping workDir"
        );

        // Pinning `workspaces.root` to `<worktreesLocation>/w` collides with the
        // implicit `<worktreesLocation>/w` default and must be rejected.
        let collision_dir = tempfile::tempdir().expect("collision tempdir");
        let collision_ws = collision_dir.path().join("ws");
        let collision_reg = Arc::new(
            SettingsRegistry::load(collision_dir.path().join("config.toml")).expect("load"),
        );
        collision_reg
            .pin(
                "workspaces.root",
                json!(collision_ws.join("w").to_string_lossy()),
                "INTENTD_WORKSPACES_DIR",
            )
            .expect("pin workspaces.root to ws/w");
        let collision_err = collision_reg
            .apply(&[(
                "workspace.worktreesLocation".to_string(),
                json!(collision_ws.to_string_lossy()),
            )])
            .expect_err(
                "derived <worktreesLocation>/w must reject collision with pinned workspaces.root",
            );
        assert!(
            matches!(collision_err, Error::InvalidParams(_))
                && collision_err.to_string().contains("overlap"),
            "{collision_err:?}"
        );

        // Tilde paths in `workspace.worktreesLocation` and pinned `workspaces.root`
        // both expand against the `home` passed to `resolve_runner_work_dir`.
        let tilde_dir = tempfile::tempdir().expect("tilde tempdir");
        let tilde_reg =
            Arc::new(SettingsRegistry::load(tilde_dir.path().join("config.toml")).expect("load"));
        tilde_reg
            .apply(&[(
                "workspace.worktreesLocation".to_string(),
                json!("~/custom-wt"),
            )])
            .expect("apply tilde worktreesLocation");
        assert_eq!(
            crate::resolve_runner_work_dir(&tilde_reg.snapshot(), Some(tilde_dir.path()))
                .expect("tilde worktreesLocation resolves against passed home"),
            Some(tilde_dir.path().join("custom-wt").join("w"))
        );
        tilde_reg
            .pin(
                "workspaces.root",
                json!("~/custom-wt/w"),
                "INTENTD_WORKSPACES_DIR",
            )
            .expect("pin tilde workspaces.root");
        let tilde_collision =
            crate::resolve_runner_work_dir(&tilde_reg.snapshot(), Some(tilde_dir.path()))
                .expect_err("tilde pinned workspaces.root colliding with ~/custom-wt/w must fail");
        assert!(
            matches!(tilde_collision, Error::InvalidParams(_))
                && tilde_collision.to_string().contains("overlap"),
            "{tilde_collision:?}"
        );

        // Pinning `workspaces.root` must NOT mask an overlap between
        // `remoteAgents.workDir` and an explicitly configured `workspace.worktreesLocation`.
        svc.update(
            &json!([{ "path": "remoteAgents.workDir", "value": runner_dir.to_string_lossy() }]),
        )
        .await
        .expect("set runner_dir");
        registry
            .pin(
                "workspaces.root",
                json!(dir.path().join("pinned-ws").to_string_lossy()),
                "INTENTD_WORKSPACES_DIR",
            )
            .expect("pin workspaces.root");
        let latent_overlap = svc
            .update(&json!([{
                "path": "workspace.worktreesLocation",
                "value": runner_dir.to_string_lossy(),
            }]))
            .await
            .expect_err("latent overlap with pinned workspaces.root must be rejected");
        assert!(
            matches!(latent_overlap, Error::InvalidParams(_))
                && latent_overlap.to_string().contains("overlap"),
            "{latent_overlap:?}"
        );

        registry
            .pin(
                "remoteAgents.workDir",
                json!(runner_dir.to_string_lossy()),
                "INTENTD_EXECUTOR_WORK_DIR",
            )
            .expect("pin workDir");
        let pin_err = svc
            .update(&json!([{ "path": "remoteAgents.workDir", "value": "" }]))
            .await
            .expect_err("pinned workDir must reject updates");
        assert!(
            matches!(pin_err, Error::InvalidParams(_))
                && pin_err.to_string().contains("INTENTD_EXECUTOR_WORK_DIR"),
            "{pin_err:?}"
        );

        // `remoteAgents.purgeIdleAfterDays`: whole days >= 0, default 7, 0 = off.
        let purge_path = REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS_PATH;
        let purge_def =
            find_definition(purge_path).expect("remoteAgents.purgeIdleAfterDays definition");
        for bad in [json!(-1), json!(1.5), json!("7"), json!(true), Value::Null] {
            assert!(purge_def.validate(&bad).is_err(), "{bad} must reject");
        }
        assert_eq!(
            remote_agents_purge_idle_after_days(&registry.snapshot().effective),
            Some(7)
        );
        svc.update(&json!([{ "path": purge_path, "value": 0 }]))
            .await
            .expect("disable idle runner purge");
        assert_eq!(
            remote_agents_purge_idle_after_days(&registry.snapshot().effective),
            None
        );
        svc.update(&json!([{ "path": purge_path, "value": 14 }]))
            .await
            .expect("set idle runner purge to 14 days");
        assert_eq!(
            remote_agents_purge_idle_after_days(&registry.snapshot().effective),
            Some(14)
        );
        svc.reset(purge_path)
            .await
            .expect("reset idle runner purge");
        assert_eq!(
            remote_agents_purge_idle_after_days(&registry.snapshot().effective),
            Some(7)
        );

        let _ = std::fs::remove_file(&tmp);
        let _ = std::fs::remove_file(&config_path);
    }

    /// `[updates]` exposes one TOML-backed boolean (`checkOnIdle`, default
    /// on) and two numbers: `idleCheckIntervalMinutes` (default 60, floor 5)
    /// and `idleGraceSeconds` (default 120, floor 10). All round-trip through
    /// the registry-wired service, the numbers reject sub-floor values, and
    /// the catalog floors agree with the read-time clamp constants.
    #[tokio::test]
    async fn updates_settings_round_trip_via_registry() {
        let check = find_definition("updates.checkOnIdle").expect("updates.checkOnIdle missing");
        assert!(!check.sensitive);
        assert!(!check.read_only);
        assert_eq!(check.category, "updates");
        assert!(matches!(check.ty, SettingType::Boolean));
        assert_eq!(check.default_value, Some(json!(true)));
        assert!(KNOWN_PATHS.contains(&"updates.checkOnIdle"));

        for (path, default, floor) in [
            ("updates.idleCheckIntervalMinutes", 60.0, 5.0),
            ("updates.idleGraceSeconds", 120.0, 10.0),
        ] {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert!(!def.sensitive, "{path} must be non-secret");
            assert!(!def.read_only, "{path} must not be read-only");
            assert_eq!(def.category, "updates");
            let SettingType::Number { min, .. } = def.ty else {
                panic!("{path} must be a number setting");
            };
            assert!(
                min.is_some_and(|m| (m - floor).abs() < f64::EPSILON),
                "{path} floor must be {floor}, got {min:?}"
            );
            assert_eq!(def.default_value, Some(json!(default)), "{path} default");
            assert!(KNOWN_PATHS.contains(&path), "{path} must be TOML-backed");
        }
        // The catalog floors/defaults and the read-time clamp constants agree.
        assert_eq!(
            check.default_value,
            Some(json!(intent_core::config::DEFAULT_UPDATES_CHECK_ON_IDLE))
        );
        assert_eq!(
            intent_core::config::DEFAULT_UPDATES_IDLE_CHECK_INTERVAL_MINUTES,
            60
        );
        assert_eq!(
            intent_core::config::MIN_UPDATES_IDLE_CHECK_INTERVAL_MINUTES,
            5
        );
        assert_eq!(intent_core::config::DEFAULT_UPDATES_IDLE_GRACE_SECONDS, 120);
        assert_eq!(intent_core::config::MIN_UPDATES_IDLE_GRACE_SECONDS, 10);

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-updates-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-updates-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // Boolean: default on, flips to off through the registry, never SQLite.
        let got = svc.get("updates.checkOnIdle").await.expect("get");
        assert_eq!(got["value"], json!(true));
        assert_eq!(got["origin"], json!("default"));
        svc.update(&json!([{ "path": "updates.checkOnIdle", "value": false }]))
            .await
            .expect("update");
        let got = svc.get("updates.checkOnIdle").await.expect("get");
        assert_eq!(got["value"], json!(false));
        assert_eq!(got["origin"], json!("file"));
        assert!(!registry.snapshot().effective.updates.check_on_idle);
        assert_eq!(
            store
                .get_setting("updates.checkOnIdle")
                .await
                .expect("read settings table"),
            None,
            "TOML-backed updates.checkOnIdle must never write a SQLite settings row"
        );
        let err = svc
            .update(&json!([{ "path": "updates.checkOnIdle", "value": "off" }]))
            .await
            .expect_err("mistyped boolean must reject");
        assert!(matches!(err, Error::InvalidParams(_)), "{err}");
        let reset = svc.reset("updates.checkOnIdle").await.expect("reset");
        assert_eq!(reset["value"], json!(true));

        for (path, default) in [
            ("updates.idleCheckIntervalMinutes", 60.0),
            ("updates.idleGraceSeconds", 120.0),
        ] {
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["value"], json!(default), "{path} default");
            assert_eq!(got["origin"], json!("default"), "{path} origin");

            svc.update(&json!([{ "path": path, "value": 45 }]))
                .await
                .expect("update");
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["value"], json!(45.0), "{path} updated");
            assert_eq!(got["origin"], json!("file"), "{path} origin");
            assert_eq!(
                store.get_setting(path).await.expect("read settings table"),
                None,
                "TOML-backed {path} must never write a SQLite settings row"
            );

            // Sub-floor values reject before anything is written.
            let err = svc
                .update(&json!([{ "path": path, "value": 1 }]))
                .await
                .expect_err("sub-floor value must reject");
            assert!(matches!(err, Error::InvalidParams(_)), "{err}");
            let got = svc.get(path).await.expect("get");
            assert_eq!(
                got["value"],
                json!(45.0),
                "{path} unchanged after rejection"
            );

            let reset = svc.reset(path).await.expect("reset");
            assert_eq!(reset["value"], json!(default), "{path} reset");
            let got = svc.get(path).await.expect("get");
            assert_eq!(got["origin"], json!("default"), "{path} origin after reset");
        }
        let effective = registry.snapshot().effective.clone();
        assert_eq!(effective.updates.idle_check_interval_minutes, 60);
        assert_eq!(effective.updates.idle_grace_seconds, 120);

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// Q1 regression: with the registry wired (production composition), a
    /// `settings.update` of a TOML-backed key persists to `config.toml` only —
    /// it must NOT write a row to the `SQLite` `settings` table, which now holds
    /// machine-state blobs + dynamic non-TOML keys exclusively.
    #[tokio::test]
    async fn update_of_toml_backed_key_does_not_write_sqlite() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-nodb-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-nodb-{tag}.toml"));
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        svc.update(&json!([{ "path": "git.autoCommit", "value": false }]))
            .await
            .expect("update TOML-backed key");

        // Effective value comes from the registry (config.toml)…
        assert_eq!(registry.get("git.autoCommit"), Some(json!(false)));
        // …and the SQLite settings table stays untouched.
        assert_eq!(
            store
                .get_setting("git.autoCommit")
                .await
                .expect("read settings table"),
            None,
            "TOML-backed keys must never write a SQLite settings row"
        );

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// monorepo#884: `sourceControl.github.exposeGitCredentialToChildren`
    /// gates whether daemon-managed GitHub credentials are injected into
    /// child process environments — a non-sensitive TOML-backed boolean,
    /// default `true` (opt-out), that round-trips through `settings.update`
    /// / `settings.reset` with config.toml persistence and `origin`.
    #[tokio::test]
    async fn expose_git_credential_to_children_is_a_toml_backed_boolean() {
        let path = "sourceControl.github.exposeGitCredentialToChildren";
        let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
        assert!(matches!(def.ty, SettingType::Boolean));
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "sourceControl");
        assert_eq!(def.default_value, Some(json!(true)));

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-gitcred-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-gitcred-{tag}.toml"));
        // Start from an empty file (not the commented default template) so
        // origins read `default` until the key is explicitly written.
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // Default-on with `default` origin.
        let got = svc.get(path).await.expect("get default");
        assert_eq!(got["value"], json!(true));
        assert_eq!(got["origin"], json!("default"));

        // Opt-out persists to config.toml with `file` origin, never SQLite.
        svc.update(&json!([{ "path": path, "value": false }]))
            .await
            .expect("update");
        let got = svc.get(path).await.expect("get updated");
        assert_eq!(got["value"], json!(false));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("exposeGitCredentialToChildren"), "{text}");
        assert_eq!(
            store.get_setting(path).await.expect("read settings table"),
            None,
            "TOML-backed keys must never write a SQLite settings row"
        );

        // Reset restores the default and strips the key from the file.
        let reset = svc.reset(path).await.expect("reset");
        assert_eq!(reset["value"], json!(true));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(
            !text.contains("exposeGitCredentialToChildren = false"),
            "{text}"
        );
        let got = svc.get(path).await.expect("get after reset");
        assert_eq!(got["value"], json!(true));
        assert_eq!(got["origin"], json!("default"));

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// `voice.openai.model` is a TOML-backed enum with the three supported
    /// `OpenAI` transcription models and the gpt-4o-transcribe default; it
    /// persists through `settings.update` to config.toml (never `SQLite`).
    #[tokio::test]
    async fn voice_openai_model_is_a_toml_backed_enum() {
        let path = "voice.openai.model";
        let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
        assert!(matches!(
            def.ty,
            SettingType::Enum(&["gpt-4o-transcribe", "gpt-4o-mini-transcribe", "whisper-1"])
        ));
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "voice");
        assert_eq!(def.default_value, Some(json!("gpt-4o-transcribe")));

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-voicemodel-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-voicemodel-{tag}.toml"));
        // Start from an empty file (not the commented default template) so
        // origins read `default` until the key is explicitly written.
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // Default with `default` origin.
        let got = svc.get(path).await.expect("get default");
        assert_eq!(got["value"], json!("gpt-4o-transcribe"));
        assert_eq!(got["origin"], json!("default"));

        // A picked model persists to config.toml with `file` origin, never SQLite.
        svc.update(&json!([{ "path": path, "value": "whisper-1" }]))
            .await
            .expect("update");
        let got = svc.get(path).await.expect("get updated");
        assert_eq!(got["value"], json!("whisper-1"));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("whisper-1"), "{text}");
        assert_eq!(
            store.get_setting(path).await.expect("read settings table"),
            None,
            "TOML-backed keys must never write a SQLite settings row"
        );

        // Values outside the enum are rejected.
        svc.update(&json!([{ "path": path, "value": "gpt-5-transcribe" }]))
            .await
            .expect_err("out-of-enum value must be rejected");

        // Reset restores the default.
        let reset = svc.reset(path).await.expect("reset");
        assert_eq!(reset["value"], json!("gpt-4o-transcribe"));
        let got = svc.get(path).await.expect("get after reset");
        assert_eq!(got["value"], json!("gpt-4o-transcribe"));
        assert_eq!(got["origin"], json!("default"));

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// The `autocomplete.*` catalog rows (PROTOCOL §5.12, v18.1): three
    /// TOML-backed, non-proposable entries under `[autocomplete]` plus two
    /// sensitive service keys that persist to the secret store, never to
    /// config.toml or `SQLite`, and read back redacted.
    #[tokio::test]
    async fn autocomplete_settings_match_the_contract() {
        let enabled = find_definition("autocomplete.enabled").expect("autocomplete.enabled");
        assert!(matches!(enabled.ty, SettingType::Boolean));
        assert_eq!(enabled.default_value, Some(json!(false)));
        let service = find_definition("autocomplete.service").expect("autocomplete.service");
        assert!(matches!(
            service.ty,
            SettingType::Enum(&["kilo", "openrouter"])
        ));
        assert_eq!(service.default_value, Some(json!("kilo")));
        let model = find_definition("autocomplete.model").expect("autocomplete.model");
        assert!(matches!(
            model.ty,
            SettingType::Enum(&["nvidia/nemotron-3.5-lightning", "particle-ai/particle-1"])
        ));
        assert_eq!(
            model.default_value,
            Some(json!("nvidia/nemotron-3.5-lightning"))
        );
        for def in [&enabled, &service, &model] {
            assert!(!def.sensitive, "{}", def.path);
            assert!(!def.read_only, "{}", def.path);
            assert_eq!(def.category, "autocomplete", "{}", def.path);
            assert!(
                KNOWN_PATHS.contains(&def.path),
                "{} must be TOML-backed",
                def.path
            );
            assert!(!def.proposable(), "{} must not be proposable", def.path);
        }
        for path in ["autocomplete.kilo.apiKey", "autocomplete.openrouter.apiKey"] {
            let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
            assert!(def.sensitive, "{path} must be a secret");
            assert!(
                !KNOWN_PATHS.contains(&path),
                "{path} must not reach config.toml"
            );
            assert!(def.default_value.is_none());
        }

        let dir = crate::test_support::test_tempdir("intentd-settings-autocomplete-");
        let store = Store::open(&dir.path().join("db.sqlite"))
            .await
            .expect("open store");
        let config_path = dir.path().join("config.toml");
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        svc.update(&json!([
            { "path": "autocomplete.enabled", "value": true },
            { "path": "autocomplete.service", "value": "openrouter" },
            { "path": "autocomplete.model", "value": "particle-ai/particle-1" },
            { "path": "autocomplete.openrouter.apiKey", "value": "sk-or-secret" },
        ]))
        .await
        .expect("update");
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("[autocomplete]"), "{text}");
        assert!(text.contains("particle-ai/particle-1"), "{text}");
        assert!(!text.contains("sk-or-secret"), "{text}");
        assert_eq!(
            store
                .get_setting("autocomplete.enabled")
                .await
                .expect("read settings table"),
            None
        );
        assert_eq!(
            secrets
                .load("autocomplete.openrouter.apiKey")
                .await
                .expect("load secret")
                .as_deref(),
            Some("sk-or-secret")
        );
        let got = svc
            .get("autocomplete.openrouter.apiKey")
            .await
            .expect("get key");
        assert!(!got.to_string().contains("sk-or-secret"), "{got}");

        svc.update(&json!([{ "path": "autocomplete.service", "value": "groq" }]))
            .await
            .expect_err("out-of-enum service must be rejected");
        svc.update(&json!([
            { "path": "autocomplete.model", "value": "particle-ai/particle-1:free" }
        ]))
        .await
        .expect_err("a :free id is not a stored model value");
    }

    /// `voice.language` is a TOML-backed optional string (no default —
    /// unset means provider auto-detection); it persists through
    /// `settings.update` to config.toml (never `SQLite`).
    #[tokio::test]
    async fn voice_language_is_a_toml_backed_optional_string() {
        let path = "voice.language";
        let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
        assert!(matches!(def.ty, SettingType::String));
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "voice");
        assert_eq!(def.default_value, None);

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-voicelang-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-voicelang-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // Unset by default with `default` origin.
        let got = svc.get(path).await.expect("get default");
        assert_eq!(got["value"], serde_json::Value::Null);
        assert_eq!(got["origin"], json!("default"));

        // A stored language persists to config.toml with `file` origin, never SQLite.
        svc.update(&json!([{ "path": path, "value": "de" }]))
            .await
            .expect("update");
        let got = svc.get(path).await.expect("get updated");
        assert_eq!(got["value"], json!("de"));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("de"), "{text}");
        assert_eq!(
            store.get_setting(path).await.expect("read settings table"),
            None,
            "TOML-backed keys must never write a SQLite settings row"
        );

        // Reset restores the unset default.
        let reset = svc.reset(path).await.expect("reset");
        assert_eq!(reset["value"], serde_json::Value::Null);
        let got = svc.get(path).await.expect("get after reset");
        assert_eq!(got["value"], serde_json::Value::Null);
        assert_eq!(got["origin"], json!("default"));

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// `model.defaultReasoningEffort` is a TOML-backed optional string (no
    /// default — unset means no global effort preference), stored as-is under
    /// `[model]`; it round-trips through `settings.update` / `settings.reset`
    /// to config.toml (never `SQLite`), and a blank string clears it to unset.
    #[tokio::test]
    async fn model_default_reasoning_effort_is_a_toml_backed_optional_string() {
        let path = "model.defaultReasoningEffort";
        let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
        assert!(matches!(def.ty, SettingType::String));
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "providers");
        assert_eq!(def.default_value, None);

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-effort-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-effort-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // Unset by default with `default` origin.
        let got = svc.get(path).await.expect("get default");
        assert_eq!(got["value"], serde_json::Value::Null);
        assert_eq!(got["origin"], json!("default"));

        // A stored level persists verbatim to config.toml, never SQLite.
        svc.update(&json!([{ "path": path, "value": "xhigh" }]))
            .await
            .expect("update");
        let got = svc.get(path).await.expect("get updated");
        assert_eq!(got["value"], json!("xhigh"));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("defaultReasoningEffort"), "{text}");
        assert!(text.contains("xhigh"), "{text}");
        assert_eq!(
            store.get_setting(path).await.expect("read settings table"),
            None,
            "TOML-backed keys must never write a SQLite settings row"
        );

        // A fresh registry over the same file reads the value back (round-trip).
        let reloaded = SettingsRegistry::load(&config_path).expect("reload registry");
        assert_eq!(reloaded.get(path), Some(json!("xhigh")));
        assert_eq!(
            reloaded
                .snapshot()
                .effective
                .model
                .default_reasoning_effort
                .as_deref(),
            Some("xhigh")
        );

        // An empty string clears it back to unset: the effective value is
        // `None` and the wire value reads `null`, so no client (and no future
        // resolution step) ever observes an explicit empty effort.
        svc.update(&json!([{ "path": path, "value": "" }]))
            .await
            .expect("clear with empty string");
        let got = svc.get(path).await.expect("get after clear");
        assert_eq!(
            got["value"],
            serde_json::Value::Null,
            "an empty string must read as unset"
        );
        assert_eq!(
            registry
                .snapshot()
                .effective
                .model
                .default_reasoning_effort
                .as_deref(),
            None,
            "an empty string must read as unset"
        );
        let reloaded = SettingsRegistry::load(&config_path).expect("reload registry");
        assert_eq!(
            reloaded.get(path),
            Some(serde_json::Value::Null),
            "a blank value in the file must read as unset"
        );

        // Reset restores the unset default.
        let reset = svc.reset(path).await.expect("reset");
        assert_eq!(reset["value"], serde_json::Value::Null);
        let got = svc.get(path).await.expect("get after reset");
        assert_eq!(got["value"], serde_json::Value::Null);
        assert_eq!(got["origin"], json!("default"));

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// `voice.workspaceVocabulary.maxTerms` is a TOML-backed bounded number
    /// (default 50, min 0, max 100 — 0 disables derivation and injection;
    /// PROTOCOL §5.12, v4.6); it persists through `settings.update` to
    /// config.toml (never `SQLite`) and rejects out-of-range values.
    #[tokio::test]
    #[expect(clippy::float_cmp)] // asserting exact literal bounds from the setting definition
    async fn voice_workspace_vocabulary_max_terms_is_a_bounded_toml_number() {
        let path = "voice.workspaceVocabulary.maxTerms";
        let def = find_definition(path).unwrap_or_else(|| panic!("{path} missing"));
        assert!(matches!(
            def.ty,
            SettingType::Number {
                min: Some(min),
                max: Some(max)
            } if min == 0.0 && max == 100.0
        ));
        assert!(!def.sensitive);
        assert!(!def.read_only);
        assert_eq!(def.category, "voice");
        assert_eq!(def.default_value, Some(json!(50.0)));

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-voicewsvocab-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-voicewsvocab-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // Default with `default` origin.
        let got = svc.get(path).await.expect("get default");
        assert_eq!(got["value"], json!(50.0));
        assert_eq!(got["origin"], json!("default"));

        // An updated cap persists to config.toml with `file` origin, never SQLite.
        svc.update(&json!([{ "path": path, "value": 0 }]))
            .await
            .expect("update to 0 (disable)");
        let got = svc.get(path).await.expect("get updated");
        assert_eq!(got["value"], json!(0.0));
        assert_eq!(got["origin"], json!("file"));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(text.contains("maxTerms = 0"), "{text}");
        assert_eq!(
            store.get_setting(path).await.expect("read settings table"),
            None,
            "TOML-backed keys must never write a SQLite settings row"
        );

        // Out-of-range and wrong-type values are rejected.
        svc.update(&json!([{ "path": path, "value": 101 }]))
            .await
            .expect_err("over max must be rejected");
        svc.update(&json!([{ "path": path, "value": -1 }]))
            .await
            .expect_err("under min must be rejected");
        svc.update(&json!([{ "path": path, "value": "fifty" }]))
            .await
            .expect_err("non-number must be rejected");

        // Reset restores the default.
        let reset = svc.reset(path).await.expect("reset");
        assert_eq!(reset["value"], json!(50.0));
        let got = svc.get(path).await.expect("get after reset");
        assert_eq!(got["value"], json!(50.0));
        assert_eq!(got["origin"], json!("default"));

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// Retired writes fail like unknown settings, including in mixed batches:
    /// validation must finish before any TOML, `SQLite`, or secret write occurs.
    #[tokio::test]
    async fn workspace_overrides_update_is_rejected_atomically() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Store::open(&dir.path().join("settings.db"))
            .await
            .expect("store");
        let config_path = dir.path().join("config.toml");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));
        let config_before = std::fs::read_to_string(&config_path).expect("read config");
        let prefix_before = svc.get("workspace.branchPrefix").await.expect("prefix");
        let secret_before = svc.get("linear.token").await.expect("token");
        let retired = json!({ "path": "model.workspaceOverrides", "value": { "ws-1": "m1" } });
        let live = vec![
            json!({ "path": "workspace.branchPrefix", "value": "feat/" }),
            json!({ "path": "workspace.changeHistory", "value": { "ws-1": [] } }),
            json!({ "path": "linear.token", "value": "new-token" }),
        ];
        for changes in [
            vec![retired.clone()],
            [vec![retired.clone()], live.clone()].concat(),
            [live, vec![retired]].concat(),
        ] {
            let err = svc
                .update(&json!(changes))
                .await
                .expect_err("retired path must fail");
            assert!(
                matches!(err, Error::InvalidParams(ref message)
                if message == "unknown setting: model.workspaceOverrides"),
                "{err}"
            );
            assert_eq!(
                svc.get("workspace.branchPrefix").await.expect("prefix"),
                prefix_before
            );
            assert_eq!(svc.get("linear.token").await.expect("token"), secret_before);
            for path in ["model.workspaceOverrides", "workspace.changeHistory"] {
                assert_eq!(store.get_setting(path).await.expect("stored setting"), None);
            }
            assert_eq!(
                std::fs::read_to_string(&config_path).expect("config"),
                config_before
            );
        }
        // Missing values follow the same validation as any unknown path.
        let err = svc
            .update(&json!([{ "path": "model.workspaceOverrides" }]))
            .await
            .expect_err("missing value must fail");
        assert!(
            matches!(err, Error::InvalidParams(ref message)
            if message == "change for model.workspaceOverrides requires a 'value'"),
            "{err}"
        );
        assert!(matches!(
            svc.get("model.workspaceOverrides").await,
            Err(Error::InvalidParams(_))
        ));
        assert!(matches!(
            svc.reset("model.workspaceOverrides").await,
            Err(Error::InvalidParams(_))
        ));
    }

    /// The retired `workspace.cowIsolation` preference is tolerated and
    /// ignored by `settings.update` (old clients still write it), never
    /// persisted, and rejected as unknown by `settings.get`/`settings.reset`.
    #[tokio::test]
    async fn cow_isolation_update_is_tolerated_and_ignored() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-cowiso-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-cowiso-{tag}.toml"));
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        let applied = svc
            .update(&json!([
                { "path": RETIRED_COW_ISOLATION_PATH, "value": true },
                { "path": "git.autoCommit", "value": false },
            ]))
            .await
            .expect("retired path must be tolerated");
        assert_eq!(applied.len(), 1, "only the live entry applies: {applied:?}");
        assert_eq!(applied[0]["path"], json!("git.autoCommit"));
        let text = std::fs::read_to_string(&config_path).unwrap_or_default();
        assert!(!text.contains("cowIsolation"), "{text}");
        assert_eq!(
            store
                .get_setting(RETIRED_COW_ISOLATION_PATH)
                .await
                .expect("read"),
            None
        );
        assert!(matches!(
            svc.get(RETIRED_COW_ISOLATION_PATH).await,
            Err(Error::InvalidParams(_))
        ));
        assert!(matches!(
            svc.reset(RETIRED_COW_ISOLATION_PATH).await,
            Err(Error::InvalidParams(_))
        ));
        assert!(find_definition(RETIRED_COW_ISOLATION_PATH).is_none());
    }

    /// monorepo#1729: the renamed `backgroundAgents.*` paths are tolerated-
    /// and-ignored by `settings.update` (pre-rename clients keep writing them)
    /// and rejected as unknown by `settings.get`/`settings.reset`.
    #[tokio::test]
    async fn background_agent_paths_update_is_tolerated_and_ignored() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-bgagents-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-bgagents-{tag}.toml"));
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        let applied = svc
            .update(&json!([
                { "path": "backgroundAgents.defaultModel", "value": "auggie:haiku" },
                { "path": "backgroundAgents.typeOverrides", "value": { "commit": "m" } },
                { "path": "backgroundAgents.providerSettings", "value": {} },
            ]))
            .await
            .expect("renamed paths must be tolerated");
        assert_eq!(applied, Vec::<Value>::new());
        assert_eq!(registry.get("quickActions.defaultModel"), Some(Value::Null));
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!text.contains("backgroundAgents"), "{text}");

        for path in RETIRED_BACKGROUND_AGENT_PATHS {
            assert!(matches!(svc.get(path).await, Err(Error::InvalidParams(_))));
            assert!(matches!(
                svc.reset(path).await,
                Err(Error::InvalidParams(_))
            ));
        }

        // A batch mixing a retired path with a live one still applies the live
        // entry instead of failing wholesale.
        let applied = svc
            .update(&json!([
                { "path": "backgroundAgents.defaultModel", "value": "auggie:haiku" },
                { "path": "quickActions.typeOverrides", "value": { "commit": "opus" } },
            ]))
            .await
            .expect("mixed batch must apply its live entry");
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0]["path"], "quickActions.typeOverrides");
        assert_eq!(
            registry.get("quickActions.typeOverrides"),
            Some(json!({ "commit": "opus" }))
        );

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// monorepo#1729: a `config.toml` still carrying `[backgroundAgents]` has
    /// its values carried over into the unset `quickActions.*` keys, and the
    /// legacy table is then stripped by [`import_legacy_settings`].
    #[tokio::test]
    async fn quick_action_migration_carries_over_legacy_table() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-qamig-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-qamig-{tag}.toml"));
        std::fs::write(
            &config_path,
            "[backgroundAgents]\ndefaultModel = \"auggie:haiku\"\ntypeOverrides = { commit = \"auggie:fast\" }\nproviderSettings = { claude-code = { mode = \"fast\" } }\n",
        )
        .expect("seed legacy config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");

        assert!(migrate_quick_action_settings(&registry));
        assert_eq!(
            registry.get("quickActions.defaultModel"),
            Some(json!("auggie:haiku"))
        );
        assert_eq!(
            registry.get("quickActions.typeOverrides"),
            Some(json!({ "commit": "auggie:fast" }))
        );
        assert_eq!(
            registry.get("quickActions.providerSettings"),
            Some(json!({ "claude-code": { "mode": "fast" } })),
            "the structurally-validated member carries over too"
        );

        import_legacy_settings(&registry, &store)
            .await
            .expect("import");
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!text.contains("backgroundAgents"), "{text}");
        assert!(text.contains("quickActions"), "{text}");

        // Second boot: the stripped file reloads, the migration is a no-op and
        // the carried-over values stay put.
        let registry2 = SettingsRegistry::load(&config_path).expect("reload registry");
        assert!(migrate_quick_action_settings(&registry2));
        assert_eq!(
            registry2.get("quickActions.defaultModel"),
            Some(json!("auggie:haiku"))
        );
        assert_eq!(
            registry2.get("quickActions.providerSettings"),
            Some(json!({ "claude-code": { "mode": "fast" } }))
        );

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// PR #1010 review: one malformed legacy member must not take its valid
    /// siblings down with it — members are applied individually, so the bad
    /// one is skipped and the rest still carry over before the legacy table
    /// is stripped. A member with no `quickActions.*` counterpart is dropped
    /// (warned about) rather than failing the carry-over.
    #[tokio::test]
    async fn quick_action_migration_skips_only_the_malformed_member() {
        let tag = uuid::Uuid::new_v4();
        let config_path = std::env::temp_dir().join(format!("intentd-settings-qabad-{tag}.toml"));
        std::fs::write(
            &config_path,
            "[backgroundAgents]\ndefaultModel = 1\ntypeOverrides = { commit = \"auggie:fast\" }\nsomethingRetired = true\n",
        )
        .expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");

        assert!(migrate_quick_action_settings(&registry));
        assert_eq!(
            registry.get("quickActions.typeOverrides"),
            Some(json!({ "commit": "auggie:fast" })),
            "a valid sibling must survive a malformed member"
        );
        assert_eq!(
            registry.origin("quickActions.defaultModel"),
            Some(SettingOrigin::Default),
            "the malformed member must be skipped, not persisted"
        );

        let _ = std::fs::remove_file(&config_path);
    }

    /// The carry-over never clobbers a `quickActions.*` key the user already
    /// set (a re-run after the first migration, or a deliberate re-pick).
    #[tokio::test]
    async fn quick_action_migration_keeps_existing_value() {
        let tag = uuid::Uuid::new_v4();
        let config_path = std::env::temp_dir().join(format!("intentd-settings-qakeep-{tag}.toml"));
        std::fs::write(
            &config_path,
            "[backgroundAgents]\ndefaultModel = \"auggie:haiku\"\n\n[quickActions]\ndefaultModel = \"auggie:opus\"\n",
        )
        .expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");

        assert!(migrate_quick_action_settings(&registry));
        assert_eq!(
            registry.get("quickActions.defaultModel"),
            Some(json!("auggie:opus")),
            "an already-set quick-action key must win over the legacy value"
        );

        let _ = std::fs::remove_file(&config_path);
    }

    /// True when the TOML text still carries an `active` key line — matched
    /// as a key assignment, not a bare substring, so fixture keys that merely
    /// contain "active" (e.g. `interactive`) can never false-fail.
    fn has_active_key(text: &str) -> bool {
        text.lines().any(|l| {
            l.trim_start()
                .strip_prefix("active")
                .is_some_and(|rest| rest.trim_start().starts_with('='))
        })
    }

    /// The retired shared quick action model and effort are copied into each
    /// action that inherited them, in the live keys and in every provider
    /// snapshot, so no quick action changes model or effort at upgrade. A
    /// compound value keeps only a bare id of its own provider. Both shared
    /// keys are then removed from the file, and a second boot is a no-op.
    #[tokio::test]
    async fn quick_action_shared_default_migration_folds_into_each_action() {
        let tag = uuid::Uuid::new_v4();
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-qashared-{tag}.toml"));
        std::fs::write(
            &config_path,
            "# keep me\n\
             [model]\ndefaultProvider = \"codex@pwork00000001\"\n\n\
             [quickActions]\ndefaultModel = \"codex:gpt-5\"\ndefaultReasoningEffort = \" low \"\n\n\
             [quickActions.typeOverrides]\ncommit = \"pinned\"\npr = \" \"\n\n\
             [quickActions.typeReasoningEffortOverrides]\npr = \"high\"\n\n\
             [quickActions.providerSettings.claude-code]\ndefaultModel = \"claude-code:sonnet\"\n\
             defaultReasoningEffort = \"max\"\ntypeOverrides = { commit = \"\" }\n\n\
             [quickActions.providerSettings.auggie]\ndefaultModel = \"codex:foreign\"\n",
        )
        .expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");

        migrate_quick_action_shared_default(&registry);
        assert_eq!(
            registry.origin("quickActions.defaultModel"),
            Some(SettingOrigin::Default)
        );
        assert_eq!(
            registry.origin("quickActions.defaultReasoningEffort"),
            Some(SettingOrigin::Default)
        );
        assert_eq!(
            registry.get("quickActions.typeOverrides"),
            Some(json!({
                "commit": "pinned", "pr": "gpt-5", "review": "gpt-5", "walkthrough": "gpt-5"
            })),
            "blank and missing actions inherit the bare shared model"
        );
        assert_eq!(
            registry.get("quickActions.typeReasoningEffortOverrides"),
            Some(json!({ "commit": "low", "pr": "high", "review": "low", "walkthrough": "low" })),
        );
        let snapshots = registry
            .get("quickActions.providerSettings")
            .expect("snapshots");
        assert_eq!(
            snapshots["claude-code"],
            json!({
                "defaultModel": "",
                "defaultReasoningEffort": "",
                "typeOverrides": {
                    "commit": "sonnet", "pr": "sonnet", "review": "sonnet", "walkthrough": "sonnet"
                },
                "typeReasoningEffortOverrides": {
                    "commit": "max", "pr": "max", "review": "max", "walkthrough": "max"
                },
            })
        );
        assert_eq!(
            snapshots["auggie"],
            json!({ "defaultModel": "" }),
            "a model of another provider is dropped, never routed elsewhere"
        );
        let text = std::fs::read_to_string(&config_path).expect("read migrated config");
        assert!(text.contains("# keep me"), "{text}");

        let registry2 = SettingsRegistry::load(&config_path).expect("reload registry");
        migrate_quick_action_shared_default(&registry2);
        assert_eq!(
            std::fs::read_to_string(&config_path).expect("re-read config"),
            text,
            "a migrated file is never rewritten"
        );

        let _ = std::fs::remove_file(&config_path);
    }

    /// The fold does not depend on the `providers.active` carry-over having
    /// succeeded: while that legacy key is still in the file, it names the
    /// provider whose compound shared model is kept.
    #[tokio::test]
    async fn quick_action_shared_default_migration_reads_a_pending_active_provider() {
        let tag = uuid::Uuid::new_v4();
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-qaactive-{tag}.toml"));
        std::fs::write(
            &config_path,
            "[providers]\nactive = \"codex\"\n\n[quickActions]\ndefaultModel = \"codex:gpt-5\"\n",
        )
        .expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        migrate_quick_action_shared_default(&registry);
        assert_eq!(
            registry.get("quickActions.typeOverrides"),
            Some(json!({
                "commit": "gpt-5", "pr": "gpt-5", "review": "gpt-5", "walkthrough": "gpt-5"
            }))
        );
        let _ = std::fs::remove_file(&config_path);
    }

    /// The shared keys stay in the catalog, read-only, during deprecation:
    /// released clients read them from `settings.list` and write them in
    /// every quick action batch, so a write is ignored instead of failing
    /// the whole batch.
    #[tokio::test]
    async fn quick_action_shared_default_update_is_tolerated_and_ignored() {
        for path in DEPRECATED_QUICK_ACTION_SHARED_PATHS {
            let def = find_definition(path).expect("deprecated path stays in the catalog");
            assert!(def.read_only, "{path} must be read-only");
        }
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-qawrite-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-qawrite-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        let applied = svc
            .update(&json!([
                { "path": "quickActions.defaultModel", "value": "gpt-5" },
                { "path": "quickActions.defaultReasoningEffort", "value": "low" },
                { "path": "quickActions.typeOverrides", "value": { "commit": "c" } },
            ]))
            .await
            .expect("a released client's quick action batch must still apply");
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0]["path"], "quickActions.typeOverrides");
        assert_eq!(
            registry.origin("quickActions.defaultModel"),
            Some(SettingOrigin::Default)
        );
        assert_eq!(
            registry.origin("quickActions.defaultReasoningEffort"),
            Some(SettingOrigin::Default)
        );

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// Upgrade path: a config that predates `model.defaultProvider` and only
    /// carries the deprecated `providers.active` has that value carried over
    /// once at boot ([`migrate_active_provider_setting`]) AND the legacy key
    /// removed from config.toml — provider resolution never consults the
    /// legacy key, so without the carry-over an upgraded install would
    /// degrade to "no default" and get self-healed to a registry-order pick
    /// (a silent provider switch). User comments survive the rewrite, and a
    /// second boot from the migrated file is a byte-identical no-op.
    #[tokio::test]
    async fn active_provider_migration_carries_legacy_value_over_and_removes_key() {
        let tag = uuid::Uuid::new_v4();
        let config_path = std::env::temp_dir().join(format!("intentd-settings-actmig-{tag}.toml"));
        std::fs::write(
            &config_path,
            "# Operator note — must survive the migration rewrite.\n\
             [providers]\nactive = \" codex \"\n\n[git]\nautoCommit = false\n",
        )
        .expect("seed legacy config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");

        migrate_active_provider_setting(&registry);
        assert_eq!(
            registry.get("model.defaultProvider"),
            Some(json!("codex")),
            "the trimmed legacy value must carry over"
        );
        assert_eq!(
            registry.origin("model.defaultProvider"),
            Some(SettingOrigin::File),
            "the carried-over value is persisted to the file layer"
        );
        let text = std::fs::read_to_string(&config_path).expect("read migrated config");
        assert!(
            !has_active_key(&text),
            "providers.active must be removed from the file: {text}"
        );
        assert!(
            text.contains("defaultProvider = \"codex\""),
            "the carried-over value must be written to the file: {text}"
        );
        assert!(
            text.contains("# Operator note — must survive the migration rewrite."),
            "user comments must survive the migration rewrite: {text}"
        );
        assert!(
            text.contains("autoCommit = false"),
            "untouched keys must survive the migration rewrite: {text}"
        );

        // Next boot from the migrated file: no key → no rewrite, byte-identical.
        let registry2 = SettingsRegistry::load(&config_path).expect("reload registry");
        migrate_active_provider_setting(&registry2);
        assert_eq!(
            std::fs::read_to_string(&config_path).expect("re-read config"),
            text,
            "a file without the legacy key is never rewritten"
        );
        assert_eq!(registry2.get("model.defaultProvider"), Some(json!("codex")));

        let _ = std::fs::remove_file(&config_path);
    }

    /// The migration removes `providers.active` from the file in every case,
    /// but never clobbers an already-set `model.defaultProvider` and never
    /// carries over an unregistered value — nothing is invented, and the
    /// removed key stays gone across reloads (no resurrection via
    /// `settings.reset`-style Null applies either).
    #[tokio::test]
    async fn active_provider_migration_removes_key_without_inventing_values() {
        let tag = uuid::Uuid::new_v4();

        // Both keys set: the target wins; the legacy key is still removed.
        let config_path = std::env::temp_dir().join(format!("intentd-settings-actkeep-{tag}.toml"));
        std::fs::write(
            &config_path,
            "[providers]\nactive = \"codex\"\n\n[model]\ndefaultProvider = \"claude-code\"\n",
        )
        .expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        migrate_active_provider_setting(&registry);
        assert_eq!(
            registry.get("model.defaultProvider"),
            Some(json!("claude-code")),
            "a set model.defaultProvider must win over the legacy key"
        );
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(
            !has_active_key(&text),
            "the legacy key is removed even when the target is set: {text}"
        );
        assert!(text.contains("defaultProvider = \"claude-code\""), "{text}");
        // A fresh load of the rewritten file agrees: the key is gone for good.
        let reloaded = SettingsRegistry::load(&config_path).expect("reload registry");
        assert_eq!(
            reloaded.origin("providers.active"),
            Some(SettingOrigin::Default),
            "the removed key must not resurrect on reload"
        );
        // settings.reset-style Null apply on the migrated key is a clean no-op
        // (the doc no longer carries it), not a resurrection.
        reloaded
            .apply(&[("providers.active".into(), Value::Null)])
            .expect("reset after migration");
        assert_eq!(
            reloaded.origin("providers.active"),
            Some(SettingOrigin::Default)
        );
        let _ = std::fs::remove_file(&config_path);

        // Unregistered value: dropped with the key, nothing carried over.
        let config_path2 = std::env::temp_dir().join(format!("intentd-settings-actbad-{tag}.toml"));
        std::fs::write(&config_path2, "[providers]\nactive = \"not-a-provider\"\n")
            .expect("seed config");
        let registry2 = SettingsRegistry::load(&config_path2).expect("load registry");
        migrate_active_provider_setting(&registry2);
        assert_eq!(
            registry2.origin("model.defaultProvider"),
            Some(SettingOrigin::Default),
            "an unregistered legacy value must not carry over"
        );
        let text2 = std::fs::read_to_string(&config_path2).expect("read config");
        assert!(
            !has_active_key(&text2),
            "an unregistered legacy value is still removed from the file: {text2}"
        );
        let _ = std::fs::remove_file(&config_path2);

        // No legacy key at all: nothing to do, file untouched byte-for-byte.
        let config_path3 =
            std::env::temp_dir().join(format!("intentd-settings-actnone-{tag}.toml"));
        let seed = "# comment only\n[git]\nautoCommit = true\n";
        std::fs::write(&config_path3, seed).expect("seed config");
        let registry3 = SettingsRegistry::load(&config_path3).expect("load registry");
        migrate_active_provider_setting(&registry3);
        assert_eq!(
            registry3.origin("model.defaultProvider"),
            Some(SettingOrigin::Default)
        );
        assert_eq!(
            std::fs::read_to_string(&config_path3).expect("re-read config"),
            seed,
            "a file without the legacy key is never rewritten"
        );
        let _ = std::fs::remove_file(&config_path3);
    }

    /// The deprecated `providers.active` cannot be recreated through the
    /// settings API after the boot migration removed it: the catalog entry is
    /// read-only, and `settings.update` tolerates-and-ignores writes to it
    /// (nothing validated, persisted, echoed, or published) so an old client's
    /// batch never fails wholesale — mirroring the retired-path treatment.
    #[tokio::test]
    async fn active_provider_update_is_tolerated_and_ignored() {
        let def = find_definition(DEPRECATED_ACTIVE_PROVIDER_PATH)
            .expect("providers.active must stay in the catalog during deprecation");
        assert!(
            def.read_only,
            "providers.active must be read-only so no write path recreates it"
        );

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-actwrite-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-actwrite-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        // A lone legacy write is ignored: nothing applied, nothing persisted.
        let applied = svc
            .update(&json!([
                { "path": "providers.active", "value": "codex" },
            ]))
            .await
            .expect("legacy providers.active write must be tolerated");
        assert_eq!(applied, Vec::<Value>::new());
        assert_eq!(
            registry.origin("providers.active"),
            Some(SettingOrigin::Default),
            "the ignored write must not resurrect the key"
        );
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!has_active_key(&text), "{text}");

        // A batch mixing the legacy path with a live one still applies the
        // live entry instead of failing wholesale.
        let applied = svc
            .update(&json!([
                { "path": "providers.active", "value": "codex" },
                { "path": "model.defaultProvider", "value": "codex" },
            ]))
            .await
            .expect("mixed batch must apply its live entry");
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0]["path"], "model.defaultProvider");
        assert_eq!(registry.get("model.defaultProvider"), Some(json!("codex")));

        // The catalog entry keeps get/reset answerable during deprecation.
        let got = svc.get("providers.active").await.expect("get");
        assert_eq!(got["origin"], json!("default"));
        svc.reset("providers.active").await.expect("reset");

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// `settings.update` rejects compound `provider:model` values on the
    /// model-valued keys with `-32602` (string keys and the map values of the
    /// object-shaped ones) instead of persisting a value the resolvers would
    /// silently discard; bare ids and blank values still pass.
    #[tokio::test]
    async fn update_rejects_compound_model_values() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-baremdl-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-baremdl-{tag}.toml"));
        std::fs::write(&config_path, "").expect("write empty config");
        let registry = SettingsRegistry::load(&config_path).expect("load registry");
        let secrets: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        let secrets = AsyncSecretStore::new(secrets);
        let svc = SettingsService::new(&store, &secrets, Some(&registry));

        for (path, value) in [
            ("model.default", json!("codex:gpt-5")),
            ("model.providerDefaults", json!({ "codex": "codex:gpt-5" })),
            (
                "quickActions.typeOverrides",
                json!({ "commit": "auggie:fast" }),
            ),
        ] {
            let err = svc
                .update(&json!([{ "path": path, "value": value }]))
                .await
                .expect_err("compound model value must reject");
            assert!(
                matches!(err, Error::InvalidParams(ref msg) if msg.contains(path)),
                "expected InvalidParams naming {path}, got {err:?}"
            );
        }

        // Bare ids and blanks pass; the map shape accepts bare values.
        svc.update(&json!([
            { "path": "model.default", "value": "gpt-5" },
            { "path": "quickActions.defaultModel", "value": "" },
            { "path": "model.providerDefaults", "value": { "codex": "gpt-5" } },
        ]))
        .await
        .expect("bare values must pass");

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// [`cleanup_retired_settings`] deletes the stale `SQLite` row left behind
    /// by the retired per-workspace override layer, and is an idempotent
    /// no-op when the row is absent.
    #[tokio::test]
    async fn cleanup_retired_settings_deletes_stale_row() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-retired-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");

        store
            .set_setting("model.workspaceOverrides", r#"{"ws1":"m1"}"#)
            .await
            .expect("seed stale row");
        store
            .set_setting(RETIRED_COW_ISOLATION_PATH, "true")
            .await
            .expect("seed stale cowIsolation row");
        cleanup_retired_settings(&store).await.expect("cleanup");
        assert_eq!(
            store
                .get_setting(RETIRED_COW_ISOLATION_PATH)
                .await
                .expect("read settings table"),
            None,
            "stale cowIsolation row must be deleted"
        );
        assert_eq!(
            store
                .get_setting("model.workspaceOverrides")
                .await
                .expect("read settings table"),
            None,
            "stale row must be deleted"
        );
        // Second run: nothing to delete, still Ok.
        cleanup_retired_settings(&store).await.expect("idempotent");

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// [`migrate_default_vocabulary`] deletes a stored `voice.vocabulary`
    /// row that exactly matches the retired 17-term default (so the new
    /// `["Intent"]` default applies), and is an idempotent no-op afterwards.
    #[tokio::test]
    async fn migrate_default_vocabulary_deletes_untouched_old_default() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-vocab-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");

        let legacy = serde_json::to_string(&json!(crate::voice_ops::LEGACY_DEFAULT_VOCABULARY))
            .expect("encode legacy default");
        store
            .set_setting(VOICE_VOCABULARY_PATH, &legacy)
            .await
            .expect("seed old default row");
        migrate_default_vocabulary(&store).await.expect("migrate");
        assert_eq!(
            store
                .get_setting(VOICE_VOCABULARY_PATH)
                .await
                .expect("read settings table"),
            None,
            "untouched old default must be deleted"
        );
        // Second run: no row, still Ok.
        migrate_default_vocabulary(&store)
            .await
            .expect("idempotent");

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// [`migrate_default_vocabulary`] never touches a user-modified list —
    /// including reorderings, subsets, and supersets of the old default —
    /// or a malformed stored blob.
    #[tokio::test]
    async fn migrate_default_vocabulary_preserves_user_modified_lists() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-vocab-user-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");

        let mut reordered: Vec<&str> = crate::voice_ops::LEGACY_DEFAULT_VOCABULARY.to_vec();
        reordered.reverse();
        let mut extended: Vec<&str> = crate::voice_ops::LEGACY_DEFAULT_VOCABULARY.to_vec();
        extended.push("Endara");
        let cases = [
            serde_json::to_string(&json!(["Endara", "TOON"])).unwrap(),
            serde_json::to_string(&json!(reordered)).unwrap(),
            serde_json::to_string(&json!(extended)).unwrap(),
            serde_json::to_string(&json!(crate::voice_ops::LEGACY_DEFAULT_VOCABULARY[..16]))
                .unwrap(),
            "not-json".to_string(),
        ];
        for stored in cases {
            store
                .set_setting(VOICE_VOCABULARY_PATH, &stored)
                .await
                .expect("seed row");
            migrate_default_vocabulary(&store).await.expect("migrate");
            assert_eq!(
                store
                    .get_setting(VOICE_VOCABULARY_PATH)
                    .await
                    .expect("read settings table"),
                Some(stored.clone()),
                "user-modified value must be preserved"
            );
        }

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// Boot-time legacy handling: a `config.toml` carrying the retired
    /// `model.workspaceOverrides` key loads (tolerated), the value is
    /// DISCARDED (the key has no catalog entry since monorepo#1000, so
    /// nothing lands in `SQLite`), the key is stripped from the file with
    /// comments preserved, and a second import is a no-op.
    #[tokio::test]
    async fn import_legacy_settings_discards_and_strips() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-legacy-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path = std::env::temp_dir().join(format!("intentd-settings-legacy-{tag}.toml"));
        std::fs::write(
            &config_path,
            "# my config\n[model]\ndefault = \"m0\"\nworkspaceOverrides = { ws1 = \"m1\" }\n",
        )
        .expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("legacy key must load");

        let stripped = import_legacy_settings(&registry, &store)
            .await
            .expect("import");
        assert_eq!(stripped, vec!["model.workspaceOverrides".to_string()]);

        // Value was discarded, never imported into SQLite.
        assert_eq!(
            store
                .get_setting("model.workspaceOverrides")
                .await
                .expect("read settings table"),
            None
        );
        // File stripped, comment + sibling key preserved.
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!text.contains("workspaceOverrides"), "{text}");
        assert!(text.contains("# my config"), "{text}");
        assert!(text.contains("default = \"m0\""), "{text}");

        // Second boot: clean load, import is a no-op.
        let registry2 = SettingsRegistry::load(&config_path).expect("clean reload");
        assert!(registry2.legacy_values().is_empty());
        assert_eq!(
            import_legacy_settings(&registry2, &store)
                .await
                .expect("no-op import"),
            Vec::<String>::new()
        );

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// A file from a build that still had the remote-agent switches
    /// (`remoteAgents.enabled`, `experimental.remoteAgents`) loads: both are
    /// discarded (no catalog entry), stripped from the file, and
    /// `remoteAgents.permission` is kept.
    #[tokio::test]
    async fn import_legacy_settings_discards_retired_remote_agent_switches() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-legacyra-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-legacyra-{tag}.toml"));
        std::fs::write(
            &config_path,
            "# my config\n[remoteAgents]\nenabled = true\npermission = \"denyAll\"\n\n[experimental]\nremoteAgents = true\n",
        )
        .expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("retired keys must load");
        assert_eq!(
            registry.snapshot().effective.remote_agents.permission,
            intent_core::settings_file::RemoteAgentPermission::DenyAll
        );
        assert!(find_definition("remoteAgents.enabled").is_none());
        assert!(find_definition("experimental.remoteAgents").is_none());

        let mut stripped = import_legacy_settings(&registry, &store)
            .await
            .expect("import");
        stripped.sort();
        assert_eq!(
            stripped,
            vec![
                "experimental".to_string(),
                "remoteAgents.enabled".to_string()
            ]
        );
        for path in ["remoteAgents.enabled", "experimental.remoteAgents"] {
            assert_eq!(store.get_setting(path).await.expect("read"), None, "{path}");
        }
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!text.contains("enabled"), "{text}");
        assert!(!text.contains("experimental"), "{text}");
        assert!(text.contains("permission = \"denyAll\""), "{text}");
        assert!(text.contains("# my config"), "{text}");

        let registry2 = SettingsRegistry::load(&config_path).expect("clean reload");
        assert!(registry2.legacy_values().is_empty());

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// A hand-edited file can carry the legacy key as a TOML table header
    /// (`[model.workspaceOverrides]`) instead of an inline table. The capture
    /// and strip paths must handle that form too — the one-shot migration
    /// would otherwise leave the retired key in the file forever.
    #[tokio::test]
    async fn import_legacy_settings_handles_table_header_form() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-legacyhdr-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-legacyhdr-{tag}.toml"));
        std::fs::write(
            &config_path,
            "# my config\n[git]\nautoCommit = false\n\n[model.workspaceOverrides]\nws1 = \"m1\"\nws2 = \"m2\"\n",
        )
        .expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("legacy header form must load");

        let stripped = import_legacy_settings(&registry, &store)
            .await
            .expect("import");
        assert_eq!(stripped, vec!["model.workspaceOverrides".to_string()]);

        // Discarded, not imported (no catalog entry since monorepo#1000).
        assert_eq!(
            store
                .get_setting("model.workspaceOverrides")
                .await
                .expect("read settings table"),
            None
        );
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!text.contains("workspaceOverrides"), "{text}");
        assert!(text.contains("# my config"), "{text}");
        assert!(text.contains("autoCommit = false"), "{text}");

        let registry2 = SettingsRegistry::load(&config_path).expect("clean reload");
        assert!(registry2.legacy_values().is_empty());

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// The strip step is best-effort: a failed file rewrite (e.g. unwritable
    /// config directory) must not fail the import — the daemon continues and
    /// the next boot retries the strip. The rewrite is an atomic temp-file +
    /// rename in the config's directory, so a read-only directory makes it
    /// fail.
    #[cfg(unix)]
    #[tokio::test]
    async fn import_legacy_settings_tolerates_strip_failure() {
        use std::os::unix::fs::PermissionsExt;

        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-legacyro-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_dir = std::env::temp_dir().join(format!("intentd-settings-legacyro-{tag}"));
        std::fs::create_dir(&config_dir).expect("mkdir");
        let config_path = config_dir.join("config.toml");
        let body = "[model]\nworkspaceOverrides = { ws1 = \"m1\" }\n";
        std::fs::write(&config_path, body).expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("legacy key must load");

        // Make the directory read-only so the temp-file rewrite fails.
        std::fs::set_permissions(&config_dir, std::fs::Permissions::from_mode(0o555))
            .expect("chmod dir read-only");

        let stripped = import_legacy_settings(&registry, &store)
            .await
            .expect("import must succeed despite strip failure");
        assert_eq!(stripped, Vec::<String>::new(), "nothing was stripped");

        // The retired value was discarded (never imported)…
        assert_eq!(
            store
                .get_setting("model.workspaceOverrides")
                .await
                .expect("read settings table"),
            None
        );
        // …and the file is untouched for the next-boot retry.
        assert_eq!(
            std::fs::read_to_string(&config_path).expect("read config"),
            body
        );

        std::fs::set_permissions(&config_dir, std::fs::Permissions::from_mode(0o755))
            .expect("chmod dir back");
        let _ = std::fs::remove_dir_all(&config_dir);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }

    /// Retired-key values are discarded regardless of shape (no catalog
    /// entry to validate against) but still stripped so the daemon does not
    /// re-warn forever.
    #[tokio::test]
    async fn import_legacy_settings_discards_invalid_values() {
        for body in [
            "[model]\nworkspaceOverrides = \"not-an-object\"\n",
            "[model]\nworkspaceOverrides = [\"m1\"]\n",
            "[model]\nworkspaceOverrides = { ws1 = 42 }\n",
        ] {
            let tag = uuid::Uuid::new_v4();
            let tmp = std::env::temp_dir().join(format!("intentd-settings-legacybad-{tag}.db"));
            let store = Store::open(&tmp).await.expect("open store");
            let config_path =
                std::env::temp_dir().join(format!("intentd-settings-legacybad-{tag}.toml"));
            std::fs::write(&config_path, body).expect("seed config");
            let registry = SettingsRegistry::load(&config_path).expect("legacy key must load");

            let stripped = import_legacy_settings(&registry, &store)
                .await
                .expect("import");
            assert_eq!(stripped, vec!["model.workspaceOverrides".to_string()]);
            assert_eq!(
                store
                    .get_setting("model.workspaceOverrides")
                    .await
                    .expect("read settings table"),
                None,
                "invalid legacy value must be discarded, not imported: {body}"
            );
            let text = std::fs::read_to_string(&config_path).expect("read config");
            assert!(!text.contains("workspaceOverrides"), "{text}");

            let _ = std::fs::remove_file(&config_path);
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                    "{}{suffix}",
                    tmp.display()
                )));
            }
        }
    }

    /// The retired `[ai]` table has no catalog entry at all: a config.toml
    /// still carrying it boots (tolerated), the values are DISCARDED (never
    /// imported into `SQLite`), and the whole table is stripped from the file
    /// with comments and sibling keys preserved.
    #[tokio::test]
    async fn import_legacy_settings_discards_and_strips_ai_table() {
        let tag = uuid::Uuid::new_v4();
        let tmp = std::env::temp_dir().join(format!("intentd-settings-legacyai-{tag}.db"));
        let store = Store::open(&tmp).await.expect("open store");
        let config_path =
            std::env::temp_dir().join(format!("intentd-settings-legacyai-{tag}.toml"));
        std::fs::write(
            &config_path,
            "# my config\n[git]\nautoCommit = false\n\n[ai]\napiUrl = \"https://api.example\"\nmodel = \"m1\"\ntemperature = 0.5\nmaxTokens = 2048\nstreamingSpeed = 10.0\n",
        )
        .expect("seed config");
        let registry = SettingsRegistry::load(&config_path).expect("legacy [ai] must load");

        let stripped = import_legacy_settings(&registry, &store)
            .await
            .expect("import");
        assert_eq!(stripped, vec!["ai".to_string()]);

        // Nothing landed in SQLite — the whole group is discarded.
        for path in [
            "ai",
            "ai.apiUrl",
            "ai.model",
            "ai.temperature",
            "ai.maxTokens",
            "ai.streamingSpeed",
        ] {
            assert_eq!(
                store.get_setting(path).await.expect("read settings table"),
                None,
                "{path} must not be imported"
            );
        }
        // File stripped; comment + sibling table preserved.
        let text = std::fs::read_to_string(&config_path).expect("read config");
        assert!(!text.contains("[ai]"), "{text}");
        assert!(!text.contains("apiUrl"), "{text}");
        assert!(text.contains("# my config"), "{text}");
        assert!(text.contains("autoCommit = false"), "{text}");

        // Second boot: clean load, import is a no-op.
        let registry2 = SettingsRegistry::load(&config_path).expect("clean reload");
        assert!(registry2.legacy_values().is_empty());

        let _ = std::fs::remove_file(&config_path);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(std::path::PathBuf::from(format!(
                "{}{suffix}",
                tmp.display()
            )));
        }
    }
}

#[cfg(test)]
mod rollback_order_tests {
    use super::*;
    use intent_core::{ServerControl, WorkspaceApi};
    use std::{
        future::{poll_fn, Future},
        pin::Pin,
        task::Poll,
    };

    struct RejectSecondSecret {
        raw: InMemorySecretStore,
        reject_rollback: bool,
        rollback: Option<(
            Arc<tokio::sync::Notify>,
            Mutex<std::sync::mpsc::Receiver<()>>,
        )>,
        newer: Option<(
            Arc<tokio::sync::Notify>,
            Mutex<std::sync::mpsc::Receiver<()>>,
        )>,
        write_order: Mutex<Vec<&'static str>>,
    }

    impl SecretStore for RejectSecondSecret {
        fn load(&self, account: &str) -> Result<Option<String>> {
            self.raw.load(account)
        }

        fn store(&self, account: &str, value: &str) -> Result<()> {
            use intent_sourcecontrol::gitlab_token::{
                EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
            };
            if account == "accounts.sentry.token" && value == "rejected-sentry" {
                return Err(Error::Internal("injected second-secret failure".into()));
            }
            if account == intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT
                && value == "original-device"
            {
                if self.reject_rollback {
                    return Err(Error::Internal("injected restoration failure".into()));
                }
                if let Some((entered, release)) = &self.rollback {
                    entered.notify_one();
                    let _ = release.lock().unwrap().recv();
                }
            }
            if account == intent_sourcecontrol::gitlab_token::SECRET_ACCOUNT && value == "newer-pat"
            {
                // Record entry before the test barrier: parking this write must
                // not hide a regression that lets it overtake compensation.
                self.write_order.lock().unwrap().push("newer write entered");
                if let Some((entered, release)) = &self.newer {
                    entered.notify_one();
                    let _ = release.lock().unwrap().recv();
                }
            }
            self.raw.store(account, value)?;
            let restored = match (account, value) {
                (SECRET_ACCOUNT, "original-device") => Some("token restored"),
                (REFRESH_SECRET_ACCOUNT, "original-refresh") => Some("refresh restored"),
                (EXPIRES_AT_SECRET_ACCOUNT, "12345") => Some("expiry restored"),
                _ => None,
            };
            if let Some(restored) = restored {
                self.write_order.lock().unwrap().push(restored);
            }
            Ok(())
        }

        fn delete(&self, account: &str) -> Result<()> {
            self.raw.delete(account)
        }
    }

    async fn failed_secret_batch_case(seeded: bool, concurrent: bool, repeated: bool) {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };
        let dir = crate::test_support::test_tempdir("settings-failed-secret-batch");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = Arc::new(SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
        registry
            .apply(&[("notifications.volume".into(), json!(0.5))])
            .unwrap();
        let (bus, mut sub) = settings_subscription(&store);
        let raw = InMemorySecretStore::default();
        let originals = [
            (SECRET_ACCOUNT, "original-device"),
            (REFRESH_SECRET_ACCOUNT, "original-refresh"),
            (EXPIRES_AT_SECRET_ACCOUNT, "12345"),
        ];
        if seeded {
            for (account, value) in originals {
                raw.store(account, value).unwrap();
            }
        }
        raw.store("accounts.sentry.token", "original-sentry")
            .unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let newer_entered = Arc::new(tokio::sync::Notify::new());
        let (newer_release_tx, newer_release_rx) = std::sync::mpsc::channel();
        let secrets = Arc::new(RejectSecondSecret {
            raw: raw.clone(),
            reject_rollback: false,
            rollback: concurrent.then_some((entered.clone(), Mutex::new(release_rx))),
            newer: concurrent.then_some((newer_entered.clone(), Mutex::new(newer_release_rx))),
            write_order: Mutex::new(Vec::new()),
        });
        let services = crate::Services::new_isolated(store)
            .with_settings_registry(registry)
            .with_secret_store(secrets.clone())
            .with_event_bus(bus);
        let writer = services.clone();
        let failed = intent_core::spawn_daemon(async move {
            let mut changes = vec![
                json!({"path":"notifications.volume", "value":0.75}),
                json!({"path":SECRET_ACCOUNT, "value":"temporary-pat"}),
            ];
            if repeated {
                changes.push(json!({"path":"accounts.sentry.token", "value":"first-sentry"}));
            }
            changes.push(json!({"path":"accounts.sentry.token", "value":"rejected-sentry"}));
            writer.settings_update(json!(changes)).await
        });
        let mut newer = services.settings_update(json!([
            {"path":SECRET_ACCOUNT, "value":"newer-pat"}
        ]));
        if concurrent {
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                entered.notified(),
            )
            .await
            .expect("rollback parked");
            assert!(
                poll_fn(|cx| Poll::Ready(newer.as_mut().poll(cx).is_pending())).await,
                "the newer request must remain pending while compensation is parked"
            );
            let ordinary = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(3)),
                services.settings_get("notifications.volume".into()),
            )
            .await
            .expect("compensation must not hold the revision gate")
            .unwrap();
            assert_eq!(ordinary["value"], json!(0.5));
            assert_eq!(ordinary["revision"], json!(0));
            release_tx.send(()).unwrap();
        }
        let error = failed.await.unwrap().expect_err("second secret must fail");
        assert!(
            error.to_string().contains("injected second-secret failure"),
            "{error}"
        );
        if concurrent {
            // Polling the outer request starts an owned task. Hold its backing
            // write through the intermediate assertions and revision-one probe.
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                newer_entered.notified(),
            )
            .await
            .expect("newer write parked");
            assert_eq!(
                *secrets.write_order.lock().unwrap(),
                [
                    "token restored",
                    "refresh restored",
                    "expiry restored",
                    "newer write entered",
                ],
                "compensation must finish before the newer write enters the backing store"
            );
        }
        for (account, value) in originals {
            assert_eq!(
                raw.load(account).unwrap().as_deref(),
                seeded.then_some(value),
                "failed batch must restore {account}"
            );
        }
        assert_eq!(
            raw.load("accounts.sentry.token").unwrap().as_deref(),
            Some("original-sentry")
        );
        let ordinary = services
            .settings_get("notifications.volume".into())
            .await
            .unwrap();
        assert_eq!(ordinary["value"], json!(0.5));
        assert_eq!(ordinary["origin"], json!("file"));
        assert_eq!(ordinary["revision"], json!(0));
        assert_no_settings_events(&mut sub).await;
        assert_next_commit_is_revision_one(&services, &mut sub).await;
        if concurrent {
            newer_release_tx.send(()).unwrap();
            let newer = newer.await.unwrap();
            assert_eq!(newer["revision"], json!(2));
            assert_eq!(
                raw.load(SECRET_ACCOUNT).unwrap().as_deref(),
                Some("newer-pat")
            );
            assert_eq!(raw.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
            assert_eq!(raw.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
            let events = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                sub.recv(),
            )
            .await
            .expect("newer settings event")
            .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].data["revision"], json!(2));
            assert_eq!(
                events[0].data["changes"],
                json!([{"path": SECRET_ACCOUNT, "value": REDACTED_PLACEHOLDER}])
            );
            assert_eq!(events[0].data["changes"], newer["applied"]);
            assert_no_settings_events(&mut sub).await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn failed_secret_batch_restores_earlier_token_and_siblings() {
        failed_secret_batch_case(true, false, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn failed_secret_batch_removes_previously_absent_token() {
        failed_secret_batch_case(false, false, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn failed_secret_batch_preserves_newer_credential() {
        failed_secret_batch_case(true, true, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn failed_secret_batch_restores_a_completed_repeated_account() {
        failed_secret_batch_case(true, false, true).await;
    }

    #[intent_test_macros::daemon_test]
    async fn failed_secret_batch_reports_incomplete_restoration() {
        use intent_sourcecontrol::gitlab_token::{
            EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
        };
        let dir = crate::test_support::test_tempdir("settings-incomplete-secret-rollback");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let (bus, mut sub) = settings_subscription(&store);
        let raw = InMemorySecretStore::default();
        for (account, value) in [
            (SECRET_ACCOUNT, "original-device"),
            (REFRESH_SECRET_ACCOUNT, "original-refresh"),
            (EXPIRES_AT_SECRET_ACCOUNT, "12345"),
        ] {
            raw.store(account, value).unwrap();
        }
        let services = crate::Services::new_isolated(store)
            .with_secret_store(Arc::new(RejectSecondSecret {
                raw: raw.clone(),
                reject_rollback: true,
                rollback: None,
                newer: None,
                write_order: Mutex::new(Vec::new()),
            }))
            .with_event_bus(bus);
        let error = services
            .settings_update(json!([
                {"path":SECRET_ACCOUNT, "value":"temporary-pat"},
                {"path":"accounts.sentry.token", "value":"rejected-sentry"}
            ]))
            .await
            .expect_err("second write and earlier restoration fail");
        let message = error.to_string();
        assert!(
            message.contains("injected second-secret failure"),
            "{message}"
        );
        assert!(
            message.contains("secret rollback was incomplete"),
            "{message}"
        );
        assert_eq!(
            raw.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("temporary-pat")
        );
        // The token and its siblings restore as one group, token first: the
        // failed token restore leaves the PAT with its cleared siblings, never
        // paired with the old device grant's refresh token and expiry.
        assert_eq!(raw.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(raw.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
        assert_no_settings_events(&mut sub).await;
        assert_next_commit_is_revision_one(&services, &mut sub).await;
    }

    async fn github_mutation_during_failed_batch(action: &str) {
        struct ParkFailure {
            raw: intent_core::FileSecretStore,
            pause: Arc<intentd_test_support::PausePoint>,
        }
        impl SecretStore for ParkFailure {
            fn load(&self, account: &str) -> Result<Option<String>> {
                self.raw.load(account)
            }
            fn delete(&self, account: &str) -> Result<()> {
                self.raw.delete(account)
            }
            fn store(&self, account: &str, value: &str) -> Result<()> {
                if account == "accounts.sentry.token" {
                    self.pause.pause_blocking();
                    return Err(Error::Internal("injected later secret failure".into()));
                }
                self.raw.store(account, value)
            }
        }
        let dir = crate::test_support::test_tempdir("settings-github-revoke-during-batch");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let bus = crate::EventBus::new(store.clone());
        let mut sub = bus.subscribe(crate::events::SubscriptionFilter {
            event_types: vec![
                intent_core::events::GITHUB_AUTH_CHANGED.into(),
                intent_core::events::SOURCE_CONTROL_AUTH_CHANGED.into(),
                "settings:changed".into(),
            ],
            ..Default::default()
        });
        let raw = intent_core::FileSecretStore::with_path(dir.path().join("secrets.json"));
        raw.store(crate::github_auth_ops::SECRET_ACCOUNT, "original-device")
            .unwrap();
        raw.store(
            crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT,
            "device",
        )
        .unwrap();
        let pause = intentd_test_support::PausePoint::new("later secret write");
        let services = crate::Services::new_isolated(store)
            .with_secret_store(Arc::new(ParkFailure {
                raw: raw.clone(),
                pause: pause.clone(),
            }))
            .with_event_bus(bus)
            .with_github_login_base_uri("http://127.0.0.1:1");
        let writer = services.clone();
        let mut failed = intent_core::spawn_daemon(async move {
            writer
                .settings_update(json!([
                    {"path":crate::github_auth_ops::SECRET_ACCOUNT, "value":"temporary-pat"},
                    {"path":"accounts.sentry.token", "value":"rejected"}
                ]))
                .await
        });
        pause.reached(&mut failed).await;
        assert_eq!(
            raw.load(crate::github_auth_ops::SECRET_ACCOUNT)
                .unwrap()
                .as_deref(),
            Some("temporary-pat")
        );
        match action {
            "revoke" => {
                timeout(
                    intentd_test_support::test_timeout(Duration::from_secs(3)),
                    services.github_revoke(),
                )
                .await
                .expect("revoke remains responsive during unrelated secret write")
                .unwrap();
            }
            "alias" => {
                timeout(
                    intentd_test_support::test_timeout(Duration::from_secs(3)),
                    services.source_control_revoke("github".into(), None),
                )
                .await
                .unwrap()
                .unwrap();
            }
            "authorize" => {
                let flow = crate::github_auth_ops::credential_tests::authorize(
                    &services,
                    raw.clone(),
                    crate::github_auth_ops::credential_tests::accept_identity(),
                )
                .await;
                timeout(
                    intentd_test_support::test_timeout(Duration::from_secs(5)),
                    flow,
                )
                .await
                .unwrap()
                .unwrap();
            }
            _ => unreachable!(),
        }
        pause.release();
        let error = failed
            .await
            .unwrap()
            .expect_err("later secret write failed");
        assert!(error.to_string().contains("injected later secret failure"));
        assert_eq!(
            raw.load(crate::github_auth_ops::SECRET_ACCOUNT).unwrap(),
            (action == "authorize").then(|| "new-device-token".into()),
            "rollback must preserve the later credential owner"
        );
        assert_eq!(
            raw.load(crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT)
                .unwrap(),
            (action == "authorize").then(|| "device".into())
        );
        assert_eq!(
            services
                .secrets
                .load(crate::github_auth_ops::SECRET_ACCOUNT)
                .await
                .unwrap(),
            (action == "authorize").then(|| "new-device-token".into()),
            "cached credential reads must agree with the surviving owner"
        );
        assert_eq!(
            services
                .settings_get("notifications.volume".into())
                .await
                .unwrap()["revision"],
            json!(0)
        );
        let mut seen = Vec::new();
        loop {
            let next = poll_fn(|cx| Poll::Ready(Box::pin(sub.recv()).as_mut().poll(cx))).await;
            match next {
                Poll::Ready(Some(events)) => seen.extend(events),
                Poll::Pending => break,
                Poll::Ready(None) => panic!("event subscription closed unexpectedly"),
            }
        }
        assert_eq!(seen.len(), 2);
        assert!(seen.iter().all(|event| event.data["status"]
            == if action == "authorize" {
                "authorized"
            } else {
                "revoked"
            }));
    }

    #[intent_test_macros::daemon_test]
    async fn failed_secret_batch_preserves_github_revoke_during_later_write() {
        github_mutation_during_failed_batch("revoke").await;
    }

    #[intent_test_macros::daemon_test]
    async fn failed_secret_batch_preserves_github_provider_revoke_during_later_write() {
        github_mutation_during_failed_batch("alias").await;
    }

    #[intent_test_macros::daemon_test]
    async fn failed_secret_batch_preserves_newer_github_authorization() {
        github_mutation_during_failed_batch("authorize").await;
    }

    async fn unsettled_secret_batch_case(repeated: bool) {
        struct ParkWrite {
            raw: InMemorySecretStore,
            pause: intentd_test_support::PausePoint,
            attempts: Mutex<Vec<String>>,
        }
        impl SecretStore for ParkWrite {
            fn load(&self, account: &str) -> Result<Option<String>> {
                self.raw.load(account)
            }
            fn store(&self, account: &str, value: &str) -> Result<()> {
                if account == "accounts.sentry.token" {
                    self.attempts.lock().unwrap().push(value.into());
                    if value == "late-write" {
                        self.pause.pause_blocking();
                    }
                }
                self.raw.store(account, value)
            }
            fn delete(&self, account: &str) -> Result<()> {
                self.raw.delete(account)
            }
        }
        let dir = crate::test_support::test_tempdir("settings-unsettled-secret-batch");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let raw = InMemorySecretStore::default();
        raw.store("linear.token", "original-linear").unwrap();
        raw.store("accounts.sentry.token", "original-sentry")
            .unwrap();
        let parked = Arc::new(ParkWrite {
            raw: raw.clone(),
            pause: intentd_test_support::PausePoint::unshared("late sentry write"),
            attempts: Mutex::new(Vec::new()),
        });
        let secrets = AsyncSecretStore::with_timings(
            parked.clone(),
            Duration::from_secs(2),
            Duration::from_millis(100),
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .with_settle_timeout(Duration::from_millis(100));
        let service = SettingsService::new(&store, &secrets, None);
        let mut changes = vec![json!({"path":"linear.token", "value":"temporary-linear"})];
        if repeated {
            changes.push(json!({"path":"accounts.sentry.token", "value":"first-write"}));
        }
        changes.push(json!({"path":"accounts.sentry.token", "value":"late-write"}));
        let error = service
            .update(&json!(changes))
            .await
            .expect_err("parked write times out");
        assert!(error.to_string().contains("timed out"), "{error}");
        assert_eq!(
            raw.load("linear.token").unwrap().as_deref(),
            Some("original-linear")
        );
        assert_eq!(
            raw.load("accounts.sentry.token").unwrap().as_deref(),
            Some(if repeated {
                "first-write"
            } else {
                "original-sentry"
            })
        );
        assert_eq!(
            *parked.attempts.lock().unwrap(),
            if repeated {
                vec!["first-write", "late-write"]
            } else {
                vec!["late-write"]
            },
            "never blindly restore the unsettled credential"
        );
        assert_eq!(secrets.detached_len("accounts.sentry.token"), 1);
        parked.pause.release();
        assert!(secrets
            .settle_detached("accounts.sentry.token")
            .await
            .unwrap());
        assert_eq!(
            raw.load("accounts.sentry.token").unwrap().as_deref(),
            Some("late-write")
        );
    }

    #[tokio::test]
    async fn failed_secret_batch_restores_completed_write_while_later_write_is_unsettled() {
        unsettled_secret_batch_case(false).await;
    }

    #[tokio::test]
    async fn failed_secret_batch_never_restores_an_unsettled_repeated_account() {
        unsettled_secret_batch_case(true).await;
    }
    fn settings_subscription(store: &Store) -> (crate::EventBus, crate::events::Subscription) {
        let bus = crate::EventBus::new(store.clone());
        let sub = bus.subscribe(crate::events::SubscriptionFilter {
            event_types: vec!["settings:changed".into()],
            ..Default::default()
        });
        (bus, sub)
    }

    async fn assert_no_settings_events(sub: &mut crate::events::Subscription) {
        let mut next = Box::pin(sub.recv());
        assert!(
            poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await,
            "a failed settings batch must not emit settings events"
        );
    }

    async fn assert_next_commit_is_revision_one(
        services: &crate::Services,
        sub: &mut crate::events::Subscription,
    ) {
        let next = services
            .settings_update(json!([{"path":"git.autoCommit","value":false}]))
            .await
            .unwrap();
        assert_eq!(next["revision"], json!(1));
        let events = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            sub.recv(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data["revision"], json!(1));
        assert_eq!(events[0].data["changes"], next["applied"]);
        assert_no_settings_events(sub).await;
    }

    struct ParkCompensatingHook {
        pause: Arc<intentd_test_support::PausePoint>,
    }
    impl ServerControl for ParkCompensatingHook {
        fn start_ws_listener(&self) -> Pin<Box<dyn Future<Output = Result<u16>> + Send + '_>> {
            Box::pin(async {
                Err(Error::Internal(
                    "injected first listener start failure".into(),
                ))
            })
        }
        fn stop_ws_listener(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async move {
                self.pause.pause().await;
            })
        }
        fn ws_listener_port(&self) -> Pin<Box<dyn Future<Output = Option<u16>> + Send + '_>> {
            Box::pin(async { None })
        }
        fn is_tcp_connection(&self) -> bool {
            false
        }
    }

    async fn compensating_hook_case(revoke: bool) {
        let dir = crate::test_support::test_tempdir("b68g-compensating-hook-order");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = Arc::new(SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
        let (bus, mut sub) = settings_subscription(&store);
        let raw = InMemorySecretStore::default();
        raw.store(crate::github_auth_ops::SECRET_ACCOUNT, "original-device")
            .unwrap();
        raw.store(
            crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT,
            "device",
        )
        .unwrap();
        let services = Arc::new(
            crate::Services::new_isolated(store)
                .with_settings_registry(registry)
                .with_secret_store(Arc::new(raw.clone()))
                .with_event_bus(bus)
                .with_github_login_base_uri("http://127.0.0.1:1"),
        );
        let parked = intentd_test_support::PausePoint::new("compensating listener stop");
        services.attach_server_control(Arc::new(ParkCompensatingHook {
            pause: parked.clone(),
        }));
        let writer = services.clone();
        let mut update = intent_core::spawn_daemon(async move {
            writer
                .settings_update(json!([
                    {"path":crate::github_auth_ops::SECRET_ACCOUNT,"value":"settings-pat"},
                    {"path":"server.wsApi.enabled","value":true}
                ]))
                .await
        });
        parked.reached(&mut update).await;
        eprintln!(
            "at compensating hook: token={:?}; method={:?}",
            raw.load(crate::github_auth_ops::SECRET_ACCOUNT).unwrap(),
            raw.load(crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT)
                .unwrap()
        );
        if revoke {
            let revoked = timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                services.github_revoke(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(revoked["ok"], json!(true));
        } else {
            raw.store(crate::github_auth_ops::SECRET_ACCOUNT, "oauth-completed")
                .unwrap();
            raw.store(
                crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT,
                "device",
            )
            .unwrap();
        }
        parked.release();
        let error = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            update,
        )
        .await
        .unwrap()
        .unwrap()
        .expect_err("start failed");
        let ordinary = services
            .settings_get("server.wsApi.enabled".into())
            .await
            .unwrap();
        assert_eq!(ordinary["value"], json!(false));
        assert_eq!(ordinary["revision"], json!(0));
        assert_no_settings_events(&mut sub).await;
        eprintln!("after compensating hook: revoke={revoke}; error={error}; token={:?}; method={:?}; ordinary={ordinary}; settings_events=0",
            raw.load(crate::github_auth_ops::SECRET_ACCOUNT).unwrap(),
            raw.load(crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT).unwrap());
        assert_next_commit_is_revision_one(&services, &mut sub).await;
        assert_eq!(raw.load(crate::github_auth_ops::SECRET_ACCOUNT).unwrap().as_deref(),
            if revoke {None} else {Some("oauth-completed")},
            "secret rollback must finish before compensating runtime hooks can admit later GitHub mutations");
        assert_eq!(
            raw.load(crate::source_control_auth_ops::GITHUB_TOKEN_METHOD_ACCOUNT)
                .unwrap()
                .as_deref(),
            if revoke { None } else { Some("device") }
        );
    }

    #[intent_test_macros::daemon_test]
    async fn compensating_hook_preserves_newer_github_revoke() {
        compensating_hook_case(true).await;
    }
    #[intent_test_macros::daemon_test]
    async fn compensating_hook_preserves_newer_github_flow() {
        compensating_hook_case(false).await;
    }

    pub(super) struct PausedRollbackStore {
        pub(super) raw: InMemorySecretStore,
        pub(super) pause: Arc<intentd_test_support::PausePoint>,
    }
    impl SecretStore for PausedRollbackStore {
        fn load(&self, account: &str) -> Result<Option<String>> {
            self.raw.load(account)
        }
        fn store(&self, account: &str, value: &str) -> Result<()> {
            self.raw.store(account, value)?;
            if account == crate::github_auth_ops::SECRET_ACCOUNT && value == "original-device" {
                self.pause.pause_blocking();
            }
            Ok(())
        }
        fn delete(&self, account: &str) -> Result<()> {
            self.raw.delete(account)
        }
    }

    #[derive(Default)]
    struct RecoverableControl {
        starts: std::sync::atomic::AtomicUsize,
        stops: std::sync::atomic::AtomicUsize,
        running: std::sync::atomic::AtomicBool,
    }
    impl ServerControl for RecoverableControl {
        fn start_ws_listener(&self) -> Pin<Box<dyn Future<Output = Result<u16>> + Send + '_>> {
            Box::pin(async move {
                if self
                    .starts
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    == 0
                {
                    return Err(Error::Internal("injected first start failure".into()));
                }
                self.running
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(5181)
            })
        }
        fn stop_ws_listener(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async move {
                self.stops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.running
                    .store(false, std::sync::atomic::Ordering::SeqCst);
            })
        }
        fn ws_listener_port(&self) -> Pin<Box<dyn Future<Output = Option<u16>> + Send + '_>> {
            Box::pin(async move {
                self.running
                    .load(std::sync::atomic::Ordering::SeqCst)
                    .then_some(5181)
            })
        }
        fn is_tcp_connection(&self) -> bool {
            false
        }
    }

    #[intent_test_macros::daemon_test]
    async fn parked_secret_rollback_preserves_newer_runtime_commit() {
        let dir = crate::test_support::test_tempdir("settings-rollback-runtime-commit");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = Arc::new(SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
        let (bus, mut sub) = settings_subscription(&store);
        let raw = InMemorySecretStore::default();
        raw.store(crate::github_auth_ops::SECRET_ACCOUNT, "original-device")
            .unwrap();
        let parked = intentd_test_support::PausePoint::new("secret rollback restore");
        let services = Arc::new(
            crate::Services::new_isolated(store)
                .with_settings_registry(registry)
                .with_secret_store(Arc::new(PausedRollbackStore {
                    raw,
                    pause: parked.clone(),
                }))
                .with_event_bus(bus),
        );
        let control = Arc::new(RecoverableControl::default());
        services.attach_server_control(control.clone());
        let writer = services.clone();
        let failed = intent_core::spawn_daemon(async move {
            writer
                .settings_update(json!([
                    {"path":crate::github_auth_ops::SECRET_ACCOUNT,"value":"settings-pat"},
                    {"path":"server.wsApi.enabled","value":true}
                ]))
                .await
        });
        parked.wait_reached().await;
        let newer = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(3)),
            services.settings_update(json!([
                {"path":"server.wsApi.enabled","value":true}
            ])),
        )
        .await
        .expect("secret compensation must not hold the revision gate")
        .unwrap();
        assert_eq!(newer["revision"], json!(1));
        parked.release();
        failed.await.unwrap().expect_err("first start failed");
        let current = services
            .settings_get("server.wsApi.enabled".into())
            .await
            .unwrap();
        assert_eq!(current["value"], json!(true));
        assert_eq!(current["revision"], json!(1));
        assert_eq!(
            control.ws_listener_port().await,
            Some(5181),
            "stale compensation must not stop the newer listener"
        );
        let events = timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            sub.recv(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].data,
            json!({"revision":1,"changes":newer["applied"]})
        );
        assert_no_settings_events(&mut sub).await;
    }

    /// A store whose write of `landed` commits and then reports an error, as
    /// a write whose caller timed out and that landed later.
    struct LandThenFail {
        raw: InMemorySecretStore,
        landed: &'static str,
    }

    impl SecretStore for LandThenFail {
        fn load(&self, account: &str) -> Result<Option<String>> {
            self.raw.load(account)
        }

        fn store(&self, account: &str, value: &str) -> Result<()> {
            self.raw.store(account, value)?;
            if value == self.landed {
                return Err(Error::Internal("write landed, then failed (test)".into()));
            }
            Ok(())
        }

        fn delete(&self, account: &str) -> Result<()> {
            self.raw.delete(account)
        }
    }

    /// A batch writes one secret twice; the second write lands but fails.
    /// The rollback must recognize the landed value as this batch's own and
    /// restore the original, not skip it as another writer's.
    #[intent_test_macros::daemon_test]
    async fn a_repeated_secret_whose_later_write_landed_is_still_restored() {
        let dir = crate::test_support::test_tempdir("settings-repeated-landed");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let raw = InMemorySecretStore::default();
        raw.store(intent_linear::token::SECRET_ACCOUNT, "original")
            .unwrap();
        let services =
            crate::Services::new_isolated(store).with_secret_store(Arc::new(LandThenFail {
                raw: raw.clone(),
                landed: "second",
            }));
        let error = services
            .settings_update(json!([
                {"path": intent_linear::token::SECRET_ACCOUNT, "value": "first"},
                {"path": intent_linear::token::SECRET_ACCOUNT, "value": "second"}
            ]))
            .await
            .expect_err("the second write fails");
        assert!(error.to_string().contains("write landed"), "{error}");
        assert_eq!(
            raw.load(intent_linear::token::SECRET_ACCOUNT)
                .unwrap()
                .as_deref(),
            Some("original")
        );
    }

    /// A server control whose listener start fails, so a batch that enables
    /// the listener runs its hook-failure rollback.
    struct FailStart;

    impl ServerControl for FailStart {
        fn start_ws_listener(&self) -> Pin<Box<dyn Future<Output = Result<u16>> + Send + '_>> {
            Box::pin(async { Err(Error::Internal("listener start failed (test)".into())) })
        }

        fn stop_ws_listener(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async {})
        }

        fn ws_listener_port(&self) -> Pin<Box<dyn Future<Output = Option<u16>> + Send + '_>> {
            Box::pin(async { None })
        }

        fn is_tcp_connection(&self) -> bool {
            false
        }
    }

    /// A database-backed key written twice in one batch is rolled back
    /// after a hook failure. The batch reaches the rollback with one applied
    /// entry per path (the last), so this also pins that the guard compares
    /// against the value that was stored.
    #[intent_test_macros::daemon_test]
    async fn a_repeated_database_setting_is_rolled_back_after_a_hook_failure() {
        let dir = crate::test_support::test_tempdir("settings-repeated-db-rollback");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let services = crate::Services::new_isolated(store.clone())
            .with_secret_store(Arc::new(InMemorySecretStore::default()));
        services.attach_server_control(Arc::new(FailStart));
        let error = services
            .settings_update(json!([
                {"path": "notifications.volume", "value": 0.5},
                {"path": "notifications.volume", "value": 0.75},
                {"path": "server.wsApi.enabled", "value": true}
            ]))
            .await
            .expect_err("the listener hook fails");
        assert!(
            error.to_string().contains("listener start failed"),
            "{error}"
        );
        assert_eq!(
            store.get_setting("notifications.volume").await.unwrap(),
            None
        );
        assert_eq!(
            store.get_setting("server.wsApi.enabled").await.unwrap(),
            None
        );
    }
}

#[cfg(test)]
mod port_assignment_publication_tests {
    use super::*;
    use intent_core::{ServerControl, WorkspaceApi};
    use std::{
        future::Future,
        pin::Pin,
        sync::atomic::{AtomicUsize, Ordering},
    };

    struct AssignPort {
        registry: Arc<SettingsRegistry>,
        port: u16,
        starts: AtomicUsize,
        fail_tunnel: bool,
    }
    impl ServerControl for AssignPort {
        fn start_ws_listener(&self) -> Pin<Box<dyn Future<Output = Result<u16>> + Send + '_>> {
            Box::pin(async move {
                self.starts.fetch_add(1, Ordering::SeqCst);
                self.registry
                    .persist_selected_ws_api_port(&self.registry.snapshot(), self.port)?;
                Ok(self.port)
            })
        }
        fn stop_ws_listener(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async {})
        }
        fn ws_listener_port(&self) -> Pin<Box<dyn Future<Output = Option<u16>> + Send + '_>> {
            Box::pin(async { None })
        }
        fn start_tunnel(&self) -> Pin<Box<dyn Future<Output = Result<String>> + Send + '_>> {
            Box::pin(async move {
                if self.fail_tunnel {
                    Err(Error::Internal("injected tunnel failure".into()))
                } else {
                    Ok("test-tunnel".into())
                }
            })
        }
        fn is_tcp_connection(&self) -> bool {
            false
        }
    }

    #[intent_test_macros::daemon_test]
    async fn settings_port_assignment_publishes_final_value_without_recursive_hooks() {
        for external in [false, true] {
            for port in [5181, 5183] {
                let dir = crate::test_support::test_tempdir("port-publication");
                let store = Store::open(&dir.path().join("state.db")).await.unwrap();
                let path = dir.path().join("config.toml");
                let registry = Arc::new(SettingsRegistry::load(path.clone()).unwrap());
                let bus = crate::EventBus::new(store.clone());
                let mut sub = bus.subscribe(crate::events::SubscriptionFilter {
                    event_types: vec!["settings:changed".into()],
                    ..Default::default()
                });
                let services = crate::Services::new_isolated(store)
                    .with_settings_registry(registry.clone())
                    .with_event_bus(bus);
                let control = Arc::new(AssignPort {
                    registry: registry.clone(),
                    port,
                    starts: AtomicUsize::new(0),
                    fail_tunnel: false,
                });
                services.attach_server_control(control.clone());
                let response = if external {
                    let _gate = services.settings_revision_gate.write().await;
                    let text = "[server.wsApi]\nenabled = true\n";
                    std::fs::write(path, text).unwrap();
                    let notice = registry.reload(text).unwrap();
                    services.apply_external_settings_change(&notice).await;
                    None
                } else {
                    Some(
                        services
                            .settings_update(json!([{"path":"server.wsApi.enabled","value":true}]))
                            .await
                            .unwrap(),
                    )
                };
                let events = tokio::time::timeout(
                    intentd_test_support::test_timeout(Duration::from_secs(5)),
                    sub.recv(),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(events.len(), 1);
                let changes = &events[0].data["changes"];
                let assignment = changes
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|entry| entry["path"] == "server.wsApi.port")
                    .unwrap();
                assert_eq!(
                    assignment,
                    &json!({"path":"server.wsApi.port","value":f64::from(port),"origin":"file"})
                );
                assert_eq!(control.starts.load(Ordering::SeqCst), 1);
                assert_eq!(events[0].data["revision"], 1);
                if let Some(response) = response {
                    assert_eq!(response["applied"], *changes);
                }
                let setting = services
                    .settings_get("server.wsApi.port".into())
                    .await
                    .unwrap();
                assert_eq!(setting["value"], json!(f64::from(port)));
                assert_eq!(setting["origin"], "file");
                assert_eq!(setting["revision"], 1);
            }
        }
    }
    #[intent_test_macros::daemon_test]
    async fn settings_port_assignment_surviving_failed_batch_gets_revision_and_event() {
        let dir = crate::test_support::test_tempdir("port-publication-rollback");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = Arc::new(SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
        let bus = crate::EventBus::new(store.clone());
        let mut sub = bus.subscribe(crate::events::SubscriptionFilter {
            event_types: vec!["settings:changed".into()],
            ..Default::default()
        });
        let services = crate::Services::new_isolated(store)
            .with_settings_registry(registry.clone())
            .with_event_bus(bus);
        let control = Arc::new(AssignPort {
            registry: registry.clone(),
            port: 5183,
            starts: AtomicUsize::new(0),
            fail_tunnel: true,
        });
        services.attach_server_control(control.clone());
        let error = services
            .settings_update(json!([
                {"path":"server.wsApi.enabled","value":true},
                {"path":"server.tunnel.enabled","value":true}
            ]))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("injected tunnel failure"));
        assert!(!registry.snapshot().effective.server.ws_api.enabled);
        assert_eq!(
            registry.snapshot().ws_api_port_policy(),
            crate::WsApiPortPolicy::Fixed(5183)
        );
        let events = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            sub.recv(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].data["changes"],
            json!([{"path":"server.wsApi.port","value":5183.0,"origin":"file"}])
        );
        assert_eq!(events[0].data["revision"], 1);
        assert_eq!(
            services
                .settings_get("server.wsApi.port".into())
                .await
                .unwrap()["revision"],
            1
        );
        assert_eq!(control.starts.load(Ordering::SeqCst), 1);
    }
    #[intent_test_macros::daemon_test]
    async fn settings_port_assignment_is_published_before_secret_rollback_releases_revision_gate() {
        use super::rollback_order_tests::PausedRollbackStore;
        use std::{future::poll_fn, task::Poll};
        let dir = crate::test_support::test_tempdir("port-publication-secret-rollback");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let registry = Arc::new(SettingsRegistry::load(dir.path().join("config.toml")).unwrap());
        let bus = crate::EventBus::new(store.clone());
        let mut sub = bus.subscribe(crate::events::SubscriptionFilter {
            event_types: vec!["settings:changed".into()],
            ..Default::default()
        });
        let raw = InMemorySecretStore::default();
        raw.store(crate::github_auth_ops::SECRET_ACCOUNT, "original-device")
            .unwrap();
        let parked = intentd_test_support::PausePoint::new("secret rollback restore");
        let services = Arc::new(
            crate::Services::new_isolated(store)
                .with_settings_registry(registry.clone())
                .with_event_bus(bus)
                .with_secret_store(Arc::new(PausedRollbackStore {
                    raw,
                    pause: parked.clone(),
                })),
        );
        let control = Arc::new(AssignPort {
            registry,
            port: 5183,
            starts: AtomicUsize::new(0),
            fail_tunnel: true,
        });
        services.attach_server_control(control.clone());
        let writer = services.clone();
        let failed = intent_core::spawn_daemon(async move {
            writer
                .settings_update(json!([
                    {"path":crate::github_auth_ops::SECRET_ACCOUNT,"value":"settings-pat"},
                    {"path":"server.wsApi.enabled","value":true},
                    {"path":"server.tunnel.enabled","value":true}
                ]))
                .await
        });
        parked.wait_reached().await;
        let assigned = services
            .settings_get("server.wsApi.port".into())
            .await
            .unwrap();
        assert_eq!(assigned["value"], 5183.0);
        assert_eq!(
            assigned["revision"], 1,
            "assignment must have a revision before another reader enters"
        );
        let first = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            sub.recv(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(
            first[0].data["changes"],
            json!([{"path":"server.wsApi.port","value":5183.0,"origin":"file"}])
        );
        let newer = services
            .settings_update(json!([{"path":"server.wsApi.port","value":62000}]))
            .await
            .unwrap();
        assert_eq!(newer["revision"], 2);
        parked.release();
        let error = failed.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("injected tunnel failure"));
        let final_port = services
            .settings_get("server.wsApi.port".into())
            .await
            .unwrap();
        assert_eq!(final_port["value"], 62000.0);
        assert_eq!(
            final_port["revision"], 2,
            "old rollback must not announce newer assignment again"
        );
        let second = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            sub.recv(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].data["changes"], newer["applied"]);
        let mut next = Box::pin(sub.recv());
        assert!(poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await);
        assert_eq!(control.starts.load(Ordering::SeqCst), 1);
    }
}

#[cfg(test)]
pub(crate) mod completion_read_tests {
    use super::*;
    use std::sync::atomic::{AtomicU8, Ordering};

    struct FailedBatch {
        original: Arc<dyn SecretStore>,
        compensation: bool,
        failures: Arc<AtomicU8>,
    }
    impl SecretStore for FailedBatch {
        fn load(&self, account: &str) -> Result<Option<String>> {
            self.original.load(account)
        }
        fn store(&self, account: &str, value: &str) -> Result<()> {
            if account == "linear.token" && value == "failed-batch-write" {
                self.failures.fetch_or(1, Ordering::SeqCst);
                return Err(Error::Internal(
                    "injected original batch persistence failure".into(),
                ));
            }
            if self.compensation
                && account == "sourceControl.gitlab.token"
                && value == "pat-original"
                && self.failures.load(Ordering::SeqCst) != 0
            {
                self.failures.fetch_or(2, Ordering::SeqCst);
                return Err(Error::Internal(
                    "injected credential compensation failure".into(),
                ));
            }
            self.original.store(account, value)
        }
        fn delete(&self, account: &str) -> Result<()> {
            self.original.delete(account)
        }
    }
    pub(crate) fn failed_batch(
        original: &AsyncSecretStore,
        compensation: bool,
    ) -> (AsyncSecretStore, Arc<AtomicU8>) {
        let mut store = original.clone();
        let failures = Arc::new(AtomicU8::new(0));
        store.inner = Arc::new(FailedBatch {
            original: original.inner.clone(),
            compensation,
            failures: failures.clone(),
        });
        (store, failures)
    }

    struct ControlledRead {
        original: Arc<dyn SecretStore>,
        failure: Arc<AtomicU8>,
    }
    impl SecretStore for ControlledRead {
        fn load(&self, account: &str) -> Result<Option<String>> {
            if account == "linear.token" {
                match self.failure.load(Ordering::SeqCst) {
                    1 => return Err(Error::Internal("completion backing read failed".into())),
                    2 => std::thread::sleep(Duration::from_millis(200)),
                    _ => {}
                }
            }
            self.original.load(account)
        }
        fn store(&self, account: &str, value: &str) -> Result<()> {
            self.original.store(account, value)
        }
        fn delete(&self, account: &str) -> Result<()> {
            self.original.delete(account)
        }
    }
    pub(crate) fn controlled(original: &AsyncSecretStore) -> (AsyncSecretStore, Arc<AtomicU8>) {
        let failure = Arc::new(AtomicU8::new(0));
        let mut store = original.clone();
        store.inner = Arc::new(ControlledRead {
            original: original.inner.clone(),
            failure: failure.clone(),
        });
        store.load_timeout = Duration::from_millis(40);
        store.cache_ttl = Duration::ZERO;
        (store, failure)
    }
    #[intent_test_macros::daemon_test]
    async fn completion_value_sqlite_failure_is_not_a_default() {
        let dir = crate::test_support::test_tempdir("completion-read-sqlite");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        store.set_setting("git.autoCommit", "false").await.unwrap();
        let secrets = AsyncSecretStore::new(Arc::new(InMemorySecretStore::default()));
        let service = SettingsService::new(&store, &secrets, None);
        assert_eq!(
            service.completion_value("git.autoCommit").await.unwrap()["value"],
            false
        );
        store.read_pool().close().await;
        assert!(
            service.completion_value("git.autoCommit").await.is_err(),
            "SQLite failure became a completion default"
        );
        // The public display getter remains intentionally best-effort.
        assert_eq!(service.get("git.autoCommit").await.unwrap()["value"], true);
        let raw: String =
            sqlx::query_scalar("SELECT value FROM settings WHERE key = 'git.autoCommit'")
                .fetch_one(store.write_pool())
                .await
                .unwrap();
        assert_eq!(raw, "false");
    }

    #[intent_test_macros::daemon_test]
    async fn completion_value_redaction_absence_and_public_display_compatibility() {
        let dir = crate::test_support::test_tempdir("completion-read-redaction");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let raw = InMemorySecretStore::default();
        raw.store("linear.token", "private-token").unwrap();
        let (secrets, failure) = controlled(&AsyncSecretStore::new(Arc::new(raw.clone())));
        let service = SettingsService::new(&store, &secrets, None);
        assert_eq!(
            service.completion_value("linear.token").await.unwrap(),
            json!({"path":"linear.token", "value":REDACTED_PLACEHOLDER})
        );
        failure.store(1, Ordering::SeqCst);
        assert!(service.completion_value("linear.token").await.is_err());
        assert_eq!(
            service.get("linear.token").await.unwrap()["value"],
            Value::Null
        );
        assert_eq!(
            raw.load("linear.token").unwrap().as_deref(),
            Some("private-token")
        );
        failure.store(0, Ordering::SeqCst);
        raw.delete("linear.token").unwrap();
        assert_eq!(
            service.completion_value("linear.token").await.unwrap(),
            json!({"path":"linear.token", "value":Value::Null})
        );
    }
}
