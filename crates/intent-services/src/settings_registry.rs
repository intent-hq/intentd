//! Layered runtime settings registry backing the `config.toml` migration.
//!
//! Effective values are layered as **schema defaults < config.toml <
//! startup pins (env/CLI flags)**. The registry owns:
//!
//! - cheap concurrent reads via an `Arc` snapshot (typed [`SettingsFile`]
//!   access plus JSON-value access keyed by dotted wire path),
//! - per-key origin tracking (`default` | `file` | `flag`),
//! - a pin API for the composition root — pinned keys reject wire mutation
//!   ([`Error::InvalidParams`], "overridden by startup flag") and their file
//!   value is ignored,
//! - [`SettingsRegistry::apply`]: stage edits, validate the rendered TOML
//!   against the startup schema, and atomically rewrite `config.toml`
//!   before publishing in-memory values. `toml_edit` preserves user
//!   comments/layout — only touched keys change in the document,
//! - [`SettingsRegistry::reload`]: strict re-parse of externally edited file
//!   text (the live-reload watcher feeds this),
//! - a `tokio::sync::watch` channel notifying subscribers of changed key
//!   sets, and
//! - a self-write guard (generation counter + a time-bounded history of
//!   content hashes of recently self-written files) so the watcher can
//!   distinguish self-writes from external edits — keeping a *history*
//!   (not just the last write) means a stale or coalesced watcher read that
//!   observes an earlier self-write is still recognized and skipped.
//!
//! **Where the document lives.** [`SettingsRegistry::load`] keeps it in a
//! `config.toml` file (the desktop and `intentd`: the watcher, the
//! self-write guard and atomic rewrites above). [`SettingsRegistry::load_from_store`]
//! keeps it in a [`SettingsDocumentStore`] instead (an orchestrator tenant's
//! Postgres row): nothing is written to disk, every write is a
//! compare-and-set on the document's revision, so of two registries on one
//! document that write from the same revision one wins and the other gets
//! [`Error::Conflict`], and [`SettingsRegistry::refresh`] picks up another
//! process's write by re-reading the revision (see
//! [`crate::settings_store_follower`]). Both publish on the same `watch`
//! channel.
//!
//! Keys are addressed by their dotted **wire path** (e.g.
//! `server.wsApi.enabled`), which maps one-to-one onto the camelCase nested
//! TOML schema. Secrets and the SQLite-backed machine-state blobs are not the
//! registry's concern: they are absent from [`KNOWN_PATHS`] and read as
//! `None`/unknown.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock, TryLockError};
use std::time::{Duration, Instant};

use intent_core::settings_file::{LegacySettings, SettingsFile};
use intent_core::{Error, Result};
use serde_json::Value;
use tokio::sync::watch;
use toml_edit::DocumentMut;

use crate::source_control_auth_ops::repository_owner::{
    GitlabCredentialGate, RepositorySettingsWrite, RepositoryWrite,
};

/// Every TOML-backed setting, addressed by its dotted wire path. Mirrors the
/// [`SettingsFile`] schema leaf-for-leaf (maps such as `providers.paths` are
/// single leaves — their dynamic children are not individually addressable).
pub(crate) const KNOWN_PATHS: &[&str] = &[
    "remoteAgents.permission",
    "remoteAgents.allowHomes",
    "remoteAgents.workDir",
    "remoteAgents.purgeIdleAfterDays",
    "daemon.mode",
    "labs.intentApps",
    "providers.active",
    "providers.enabled",
    "providers.order",
    "providers.paths",
    "providers.fastMode",
    "model.default",
    "model.defaultProvider",
    "model.providerDefaults",
    "model.defaultReasoningEffort",
    "quickActions.defaultModel",
    "quickActions.typeOverrides",
    "quickActions.defaultReasoningEffort",
    "quickActions.typeReasoningEffortOverrides",
    "quickActions.providerSettings",
    "specialists.default",
    "specialists.dir",
    "workspace.branchPrefix",
    "workspace.worktreesLocation",
    "workspace.sshKeyPath",
    "workspace.defaultShell",
    "workspace.autoArchiveIdleAfterDays",
    "workspace.purgeArchivedAfterDays",
    "workspace.autoRetireArchivedAfterDays",
    "workspace.repoCacheRefreshHours",
    "git.autoCommit",
    "mcp.enableUserServers",
    "mcp.disabledServers",
    "notifications.enabled",
    "notifications.soundEnabled",
    "notifications.soundOnlyWhenUnfocused",
    "notifications.volume",
    "rtk.enabled",
    "push.relayEnabled",
    "server.socketPath",
    "server.bindAddress",
    "server.port",
    "server.originAllowList",
    "server.maxOutstandingRpcs",
    "server.wsApi.enabled",
    "server.wsApi.port",
    "server.tunnel.enabled",
    "server.tunnel.derpUrl",
    "server.tunnel.only",
    "server.tls.enabled",
    "server.auth.enabled",
    "sourceControl.activeProvider",
    "sourceControl.github.tokenSource",
    "sourceControl.github.apiBaseUrl",
    "sourceControl.github.oauthClientId",
    "sourceControl.github.exposeGitCredentialToChildren",
    "sourceControl.gitlab.host",
    "sourceControl.gitlab.instanceBaseUrl",
    "sourceControl.gitlab.oauthClientId",
    "sourceControl.gitlab.apiBaseUrl",
    "sourceControl.gitlab.shareTokenWithRemoteMachines",
    "identity.provider",
    crate::sentry_ops::ORGANIZATION_SETTING_PATH,
    "voice.provider",
    "voice.language",
    "voice.openai.model",
    "voice.fal.model",
    "voice.whisper.model",
    "voice.whisper.allowOnOrchestrator",
    "voice.workspaceVocabulary.maxTerms",
    "autocomplete.enabled",
    "autocomplete.service",
    "autocomplete.model",
    "context.enabled",
    "context.auggiePath",
    "context.allowIndexing",
    "storage.dataDir",
    "storage.autoCleanupEnabled",
    "storage.lowSpaceThresholdGb",
    "storage.targetFreeSpaceGb",
    "storage.predictHorizonHours",
    "storage.idleArtifactAgeHours",
    "storage.autoCleanupIncludeArchivedWorkspaces",
    "workspaces.root",
    "logging.level",
    "agents.maxConcurrent",
    "agents.maxConcurrentAdapters",
    "agents.maxTopLevelAgents",
    "agents.maxSubAgents",
    "agents.maxDelegationDepth",
    "agents.memoryBudgetMb",
    "agents.workloadMemoryMaxMb",
    "agents.acpNodeMaxOldSpaceMb",
    "agents.idleReapMinutes",
    "agents.reportToParentDebounceSeconds",
    "agents.historyReplayToolContentChars",
    "agents.toolPayloadRetentionDays",
    "agents.resumeInterruptedOnStart",
    "agents.permissionPolicy",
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
    "prMonitor.debounceSeconds",
    "prMonitor.maxPerAgent",
    "prMonitor.pollSeconds",
    "prMonitor.hourlyRequestBudget",
    "prMonitor.quotaSharePercent",
    "prCache.maxAgeSeconds",
    "updates.checkOnIdle",
    "updates.idleCheckIntervalMinutes",
    "updates.idleGraceSeconds",
    "sharing.machineName",
    "sharing.maxGuestsPerWorkspace",
    "sharing.maxGuestConnections",
    "sharing.maxConnectionsPerGuest",
];

/// Where a key's effective value comes from (lowest to highest precedence).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SettingOrigin {
    /// Schema default — the key is absent from the file and not pinned.
    Default,
    /// Explicitly present in `config.toml`.
    File,
    /// Pinned at boot by a startup flag / env var; file value ignored.
    Flag,
}

/// Binding policy for the secure WSS listener. The effective default remains
/// 5181 for older clients, but only an absent, unpinned key permits selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsApiPortPolicy {
    /// Select once, then persist the bound port before advertising readiness.
    Unassigned,
    /// Bind exactly this configured or startup-pinned port; never fall back.
    Fixed(u16),
}

impl SettingOrigin {
    /// Wire spelling of the origin (`default` | `file` | `flag`).
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            SettingOrigin::Default => "default",
            SettingOrigin::File => "file",
            SettingOrigin::Flag => "flag",
        }
    }
}

/// Payload broadcast on the watch channel after `apply`/`reload` changes
/// effective values. `generation` is the self-write generation at send time.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SettingsChanged {
    /// Self-write generation when the change was published.
    pub generation: u64,
    /// Dotted wire paths whose effective value changed, or whose WSS port
    /// assignment policy changed even though its numeric value did not.
    pub changed: BTreeSet<String>,
}

/// How many recent self-write stamps the guard keeps. Under rapid successive
/// writes a debounced watcher read can observe the file at any of the last
/// few self-writes (stale read across the atomic rename, or a coalesced
/// event burst processed after later writes), so one stamp is not enough.
const SELF_WRITE_HISTORY: usize = 8;

/// How long a self-write stamp counts as "recent" for the guard. Watcher
/// reads land within the debounce window (milliseconds); anything older is
/// a human-timescale edit that should reload normally even if it happens to
/// byte-match an old self-write.
const SELF_WRITE_WINDOW: Duration = Duration::from_secs(10);

/// Identity of one file content the registry itself wrote — the file watcher
/// compares against the recent history of these to suppress self-write
/// events (see [`SettingsRegistry::is_self_write`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WriteStamp {
    /// Monotonic counter, incremented on every successful self-write.
    pub generation: u64,
    /// Hash of the exact file content written (see
    /// [`SettingsRegistry::is_self_write`]).
    pub content_hash: u64,
}

/// A settings document as a [`SettingsDocumentStore`] holds it: the TOML
/// text and its revision (1 or more; each write adds one).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSettings {
    pub text: String,
    pub revision: u64,
}

/// What [`SettingsDocumentStore::compare_and_set`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingsWrite {
    /// The document was written at this new revision.
    Written(u64),
    /// Another write came first: nothing was written, and the document is
    /// at this revision (0: still none).
    Conflict(u64),
}

/// Where a store-backed [`SettingsRegistry`] keeps its document instead of
/// `config.toml` (an orchestrator tenant's Postgres row). Calls are
/// synchronous and short: the registry makes them under its writer lock.
pub trait SettingsDocumentStore: Send + Sync {
    /// The stored document; `None` before the first write.
    ///
    /// # Errors
    /// When the store cannot be read.
    fn load(&self) -> Result<Option<StoredSettings>>;

    /// Write `text` if the document is still at `expected` (0: none yet).
    ///
    /// # Errors
    /// When the store cannot be written (a lost tenant included); a lost
    /// race is [`SettingsWrite::Conflict`], not an error.
    fn compare_and_set(&self, expected: u64, text: &str) -> Result<SettingsWrite>;

    /// A name for the document in logs and errors (never a filesystem path).
    fn label(&self) -> String;
}

/// The error a store-backed write gets when another process wrote first.
fn revision_conflict(held: u64, current: u64) -> Error {
    Error::Conflict {
        current: serde_json::json!({
            "settingsRevision": current,
            "heldRevision": held,
            "message": "settings were changed by another process; \
                        the newer settings are loaded, retry the change",
        }),
    }
}

/// A boot-time pin: the value that overrides the file, plus the flag/env
/// label used in rejection messages (e.g. `--insecure`, `INTENTD_TCP_PORT`).
#[derive(Debug, Clone)]
struct Pin {
    value: Value,
    flag: String,
}

/// Mutation-side state, guarded by a `Mutex`. Readers never touch this — they
/// clone the `Arc<SettingsSnapshot>` instead.
#[derive(Clone)]
struct Inner {
    /// Typed parse of the file (schema defaults merged with file values).
    file: SettingsFile,
    /// Raw document for comment-preserving write-back.
    doc: DocumentMut,
    /// Exact last loaded/written bytes, before read-time normalization.
    source_text: String,
    /// Legacy values captured at load
    /// ([`intent_core::settings_file::LEGACY_SETTINGS_PATHS`] keys found in
    /// the file), pending the one-time boot import-and-strip.
    legacy: LegacySettings,
    /// Boot-time pins keyed by dotted wire path.
    pins: BTreeMap<String, Pin>,
    /// Self-write generation counter.
    generation: u64,
    /// Recent self-written file contents (oldest first, newest last), capped
    /// at [`SELF_WRITE_HISTORY`] entries; each stamp carries the write time
    /// so only writes within [`SELF_WRITE_WINDOW`] count as self-writes.
    recent_writes: VecDeque<(WriteStamp, Instant)>,
    /// The store revision `source_text` came from (store backend only; 0
    /// for a file, and for a store document never written).
    revision: u64,
}

impl Inner {
    /// Record a successful self-write of `text`: bump the generation and
    /// push its stamp onto the bounded history.
    fn record_write(&mut self, text: &str) {
        self.source_text = text.to_string();
        self.generation += 1;
        if self.recent_writes.len() == SELF_WRITE_HISTORY {
            self.recent_writes.pop_front();
        }
        self.recent_writes.push_back((
            WriteStamp {
                generation: self.generation,
                content_hash: content_hash(text),
            },
            Instant::now(),
        ));
    }
}

/// Immutable view of the effective settings, cheap to clone via `Arc`.
#[derive(Debug, Clone)]
pub struct SettingsSnapshot {
    /// Typed effective values (defaults ⊕ file ⊕ pins) for direct access,
    /// e.g. `snapshot.effective.server.ws_api.enabled`.
    pub effective: SettingsFile,
    /// The same values as a nested JSON tree, for path-keyed access.
    effective_json: Value,
    /// Origin per known dotted wire path.
    origins: BTreeMap<String, SettingOrigin>,
}

impl SettingsSnapshot {
    /// Distinguish an unassigned installation from an explicit port, including
    /// an explicit 5181. Retain this snapshot across binding and pass it to
    /// [`SettingsRegistry::persist_selected_ws_api_port`] before readiness.
    #[must_use]
    pub fn ws_api_port_policy(&self) -> WsApiPortPolicy {
        if self.origin("server.wsApi.port") == Some(SettingOrigin::Default) {
            WsApiPortPolicy::Unassigned
        } else {
            WsApiPortPolicy::Fixed(self.effective.server.ws_api.port)
        }
    }

    /// Effective JSON value for a dotted wire path. `None` for unknown paths
    /// (including secrets and SQLite-backed state blobs, which are not this
    /// registry's concern). Known-but-unset optional keys read `Some(Null)`.
    #[must_use]
    pub fn get(&self, path: &str) -> Option<Value> {
        if !KNOWN_PATHS.contains(&path) {
            return None;
        }
        json_get(&self.effective_json, path).cloned()
    }

    /// Origin of a dotted wire path, or `None` when unknown.
    #[must_use]
    pub fn origin(&self, path: &str) -> Option<SettingOrigin> {
        self.origins.get(path).copied()
    }

    /// All known paths with their origins (for `settings.list`-style views).
    #[must_use]
    pub fn origins(&self) -> &BTreeMap<String, SettingOrigin> {
        &self.origins
    }
}

/// Guard checked before persisting or adopting a `remoteAgents.workDir` change
/// (used by the executor to ensure legacy workspace homes in the old base are
/// durably tracked before switching away).
pub type RunnerWorkDirChangeGuard =
    Arc<dyn Fn(&SettingsSnapshot, &SettingsSnapshot) -> Result<()> + Send + Sync>;

/// Layered runtime settings store. See the module docs for the full contract.
pub struct SettingsRegistry {
    repository_gate: OnceLock<GitlabCredentialGate>,
    runner_work_dir_guard: OnceLock<RunnerWorkDirChangeGuard>,
    #[cfg(test)]
    pub(crate) context_publication_probe: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// The `config.toml` path, or for a store backend a name that is never
    /// on disk ([`SettingsRegistry::config_path`]).
    path: PathBuf,
    /// The store backend; `None` for the file.
    store: Option<Arc<dyn SettingsDocumentStore>>,
    /// Serializes every mutation (apply, pin, reload, legacy strip, port
    /// assignment). A mutation holds it across its document write — for a
    /// store backend a compare-and-set that can wait out the tenant's writer
    /// budget — while `inner` is only locked for short in-memory steps, so
    /// readers (`generation`, `validate`, `preview`, the self-write guard,
    /// reload preparation) never wait on an in-flight write. Order: `writer`
    /// before `inner`.
    writer: Mutex<()>,
    inner: Mutex<Inner>,
    /// `inner.revision`, readable without any lock
    /// ([`SettingsRegistry::store_revision`]).
    revision: AtomicU64,
    snapshot: RwLock<Arc<SettingsSnapshot>>,
    tx: watch::Sender<SettingsChanged>,
}

/// Fully parsed candidate tied to the snapshot it was prepared from. The
/// original caller must acquire credential gates before the revision gate.
pub(crate) struct PreparedRepositorySettings {
    expected: Arc<SettingsSnapshot>,
    candidate: Inner,
    snapshot: Arc<SettingsSnapshot>,
    /// Prepared from a store document another process wrote: publication
    /// never waits behind an in-flight write ([`SettingsRegistry::publish_repository_reload`]).
    from_store: bool,
}
impl PreparedRepositorySettings {
    pub(crate) fn snapshot(&self) -> &SettingsSnapshot {
        &self.snapshot
    }
}

impl SettingsRegistry {
    pub(crate) fn install_repository_boundary(&self, gate: GitlabCredentialGate) -> Result<()> {
        self.repository_gate
            .set(gate)
            .map_err(|_| Error::Internal("repository settings boundary already installed".into()))
    }

    /// Install a guard checked before persisting or adopting any change to
    /// `remoteAgents.workDir` (applied on `settings.update`, `reload`, and `pin`).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if a guard was already installed.
    pub fn install_runner_work_dir_guard(&self, guard: RunnerWorkDirChangeGuard) -> Result<()> {
        self.runner_work_dir_guard
            .set(guard)
            .map_err(|_| Error::Internal("runner workDir guard already installed".into()))
    }

    pub(crate) fn preview(&self, changes: &[(String, Value)]) -> Result<Arc<SettingsSnapshot>> {
        let inner = self.inner.lock().expect("settings registry lock poisoned");
        Self::validate_changes(&inner, changes).map(|(_, _, snapshot)| snapshot)
    }

    fn before_repository_publication(
        &self,
        snapshot: &SettingsSnapshot,
        write: Option<&RepositorySettingsWrite>,
        auth: Option<&RepositoryWrite>,
    ) -> Result<()> {
        // Every caller holds the existing registry writer lock. Compare the
        // actual effective block, including pins, at publication time.
        let old = self.snapshot();
        if old.effective.source_control.gitlab != snapshot.effective.source_control.gitlab
            && snapshot
                .effective
                .source_control
                .gitlab
                .instance_base_url
                .is_some()
        {
            crate::source_control_auth_ops::repository_owner::logical_instance(
                &snapshot.effective.source_control.gitlab,
            )?;
        }
        if let Some(gate) = self.repository_gate.get() {
            gate.before_settings_publication(&old, snapshot, write, auth)?;
        }
        let runner_dir_changed =
            old.effective.remote_agents.work_dir != snapshot.effective.remote_agents.work_dir;
        let worktrees_changed_while_runner_unset = old.effective.workspace.worktrees_location
            != snapshot.effective.workspace.worktrees_location
            && crate::settings::remote_agents_work_dir(&snapshot.effective).is_none();
        if runner_dir_changed || worktrees_changed_while_runner_unset {
            if let Some(guard) = self.runner_work_dir_guard.get() {
                guard(&old, snapshot)?;
            }
        }
        Ok(())
    }

    fn repository_published(&self, snapshot: &SettingsSnapshot) {
        if let Some(gate) = self.repository_gate.get() {
            gate.settings_published(snapshot);
        }
        #[cfg(test)]
        {
            let probe = self.context_publication_probe.lock().unwrap().take();
            if let Some(probe) = probe {
                probe();
            }
        }
    }

    /// Load (or initialize) `config.toml` at `path` and build the registry.
    /// Missing file ⇒ the fully-commented default template is written first
    /// (via [`SettingsFile::load_or_init_with_legacy`]); malformed file ⇒
    /// error. Known [`intent_core::settings_file::LEGACY_SETTINGS_PATHS`]
    /// keys are tolerated — their values are captured for the boot-time
    /// import-and-strip
    /// ([`SettingsRegistry::legacy_values`] / [`SettingsRegistry::strip_legacy`]).
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` if the config file is malformed (fails to parse or validate in [`SettingsFile::load_or_init_with_legacy`]); `Error::Internal` if the file cannot be read or initialized.
    pub fn load(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let (file, legacy) = SettingsFile::load_or_init_with_legacy(&path)?;
        let text = std::fs::read_to_string(&path).map_err(|e| {
            Error::Internal(format!("could not read config {}: {e}", path.display()))
        })?;
        let mut doc: DocumentMut = text.parse().map_err(|e| {
            Error::Internal(format!("could not parse config {}: {e}", path.display()))
        })?;
        sync_normalized_compounds(&mut doc, &file)?;
        let inner = Inner {
            file,
            doc,
            source_text: text,
            legacy,
            pins: BTreeMap::new(),
            generation: 0,
            recent_writes: VecDeque::new(),
            revision: 0,
        };
        Self::from_inner(path, None, inner)
    }

    /// Build the registry over a [`SettingsDocumentStore`] instead of a
    /// file (see the module docs): the stored document, or the default
    /// template when there is none yet (held in memory at revision 0; the
    /// first write creates the document). Nothing is written to disk, now
    /// or later.
    ///
    /// # Errors
    ///
    /// When the store cannot be read, or its document is malformed.
    pub fn load_from_store(store: Arc<dyn SettingsDocumentStore>) -> Result<Self> {
        let stored = store.load()?;
        let (text, revision) = stored.map_or_else(
            || {
                (
                    intent_core::settings_file::DEFAULT_CONFIG_TEMPLATE.to_owned(),
                    0,
                )
            },
            |stored| (stored.text, stored.revision),
        );
        let label = store.label();
        let (file, legacy) = SettingsFile::parse_str_with_legacy(&text)
            .map_err(|e| Error::InvalidInput(format!("settings {label}: {e}")))?;
        let mut doc: DocumentMut = text
            .parse()
            .map_err(|e| Error::Internal(format!("could not parse settings {label}: {e}")))?;
        sync_normalized_compounds(&mut doc, &file)?;
        let inner = Inner {
            file,
            doc,
            source_text: text,
            legacy,
            pins: BTreeMap::new(),
            generation: 0,
            recent_writes: VecDeque::new(),
            revision,
        };
        Self::from_inner(PathBuf::from(label), Some(store), inner)
    }

    fn from_inner(
        path: PathBuf,
        store: Option<Arc<dyn SettingsDocumentStore>>,
        inner: Inner,
    ) -> Result<Self> {
        let snapshot = Arc::new(build_snapshot(&inner)?);
        let (tx, _rx) = watch::channel(SettingsChanged::default());
        Ok(Self {
            repository_gate: OnceLock::new(),
            runner_work_dir_guard: OnceLock::new(),
            #[cfg(test)]
            context_publication_probe: Mutex::new(None),
            path,
            store,
            writer: Mutex::new(()),
            revision: AtomicU64::new(inner.revision),
            inner: Mutex::new(inner),
            snapshot: RwLock::new(snapshot),
            tx,
        })
    }

    /// Take the mutation lock (see the `writer` field).
    fn lock_writer(&self) -> MutexGuard<'_, ()> {
        self.writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The mutation state, cloned under a short lock. Callers hold
    /// [`Self::lock_writer`], so it cannot change until they install theirs.
    fn current(&self) -> Inner {
        self.inner
            .lock()
            .expect("settings registry lock poisoned")
            .clone()
    }

    /// Install `inner` as the mutation state (the caller holds the writer
    /// lock), keeping the lock-free revision in step.
    fn install(&self, held: &mut Inner, inner: Inner) {
        self.revision.store(inner.revision, Ordering::SeqCst);
        *held = inner;
    }

    /// Whether a mutation (and so possibly a store write) is in progress.
    #[must_use]
    pub fn write_in_flight(&self) -> bool {
        matches!(self.writer.try_lock(), Err(TryLockError::WouldBlock))
    }

    /// Persist `text` as the successor of `inner`'s document: an atomic
    /// file rewrite (checked against `inner`'s exact text when `checked`),
    /// or a compare-and-set on `inner`'s store revision. Returns the new
    /// revision (0 for a file).
    fn write_document(&self, inner: &Inner, text: &str, checked: bool) -> Result<u64> {
        match &self.store {
            None => {
                atomic_write_checked(
                    &self.path,
                    text,
                    checked.then_some(inner.source_text.as_str()),
                )?;
                Ok(0)
            }
            Some(store) => match store.compare_and_set(inner.revision, text)? {
                SettingsWrite::Written(revision) => Ok(revision),
                SettingsWrite::Conflict(current) => {
                    tracing::info!(
                        settings = %self.path.display(),
                        held = inner.revision,
                        current,
                        "settings write lost to another process's write"
                    );
                    Err(revision_conflict(inner.revision, current))
                }
            },
        }
    }

    /// Whether this registry keeps its document in a store, not a file.
    #[must_use]
    pub fn is_store_backed(&self) -> bool {
        self.store.is_some()
    }

    /// The store revision of the current document (0 for a file, and for a
    /// store document never written). Lock-free: never waits on a write.
    #[must_use]
    pub fn store_revision(&self) -> u64 {
        self.revision.load(Ordering::SeqCst)
    }

    /// Re-read a store-backed document: `Some` when another process wrote a
    /// newer revision than this registry holds, `None` when it is current
    /// (or this registry is file-backed, or the document is not written
    /// yet). Adopt it with [`Self::prepare_stored_reload_at`].
    ///
    /// # Errors
    ///
    /// When the store cannot be read.
    pub fn fetch_newer(&self) -> Result<Option<StoredSettings>> {
        let Some(store) = &self.store else {
            return Ok(None);
        };
        let held = self.store_revision();
        Ok(store.load()?.filter(|stored| stored.revision > held))
    }

    /// Adopt another process's newer write in place, without the services'
    /// runtime hooks or events (those run when the follower adopts it
    /// through `Services`, see [`crate::settings_store_follower`]). Returns
    /// the changed-key notice, empty when the document is current.
    ///
    /// # Errors
    ///
    /// When the store cannot be read, or the stored document is malformed
    /// (the registry keeps its last-good state).
    pub fn refresh(&self) -> Result<SettingsChanged> {
        let Some(stored) = self.fetch_newer()? else {
            return Ok(SettingsChanged {
                generation: self.generation(),
                changed: BTreeSet::new(),
            });
        };
        let prepared = self.prepare_stored_reload_at(&stored, self.snapshot())?;
        self.publish_repository_reload(prepared, None)
    }

    /// Legacy values captured at load (dotted wire path → JSON value; empty
    /// when the file had none). Non-empty until [`SettingsRegistry::strip_legacy`]
    /// runs.
    pub(crate) fn legacy_values(&self) -> LegacySettings {
        self.inner
            .lock()
            .expect("settings registry lock poisoned")
            .legacy
            .clone()
    }

    /// One-time boot cleanup: remove every captured
    /// [`intent_core::settings_file::LEGACY_SETTINGS_PATHS`] key from
    /// `config.toml` with a comment-preserving rewrite (temp file +
    /// rename; only the legacy keys change in the document) and clear the
    /// captured map. No-op when nothing was captured. Returns the stripped
    /// paths. Callers run this only **after** the captured values are safely
    /// persisted elsewhere, so a failed import keeps the file intact for the
    /// next boot to retry.
    pub(crate) fn strip_legacy(&self) -> Result<Vec<String>> {
        let _writer = self.lock_writer();
        let mut inner = self.current();
        if inner.legacy.is_empty() {
            return Ok(Vec::new());
        }
        let stripped: Vec<String> = inner.legacy.keys().cloned().collect();
        // Strip on a clone and only swap it in after the write succeeds, so a
        // failed rewrite leaves the in-memory document in sync with the file.
        let mut doc = inner.doc.clone();
        for path in &stripped {
            doc_remove(&mut doc, path);
        }
        let text = doc.to_string();
        SettingsFile::parse_str(&text)?;
        let revision = self.write_document(&inner, &text, false)?;
        inner.doc = doc;
        inner.record_write(&text);
        inner.revision = revision;
        inner.legacy.clear();
        let mut held = self.inner.lock().expect("settings registry lock poisoned");
        self.install(&mut held, inner);
        Ok(stripped)
    }

    /// The `config.toml` path this registry reads and writes. A
    /// store-backed registry has no file: this is then its document's
    /// label, never a path on disk (see [`Self::file_path`]).
    pub fn config_path(&self) -> &Path {
        &self.path
    }

    /// The `config.toml` path, or `None` for a store-backed registry.
    #[must_use]
    pub fn file_path(&self) -> Option<&Path> {
        self.store.is_none().then_some(self.path.as_path())
    }

    /// All dotted wire paths the registry manages.
    #[cfg(test)]
    pub(crate) fn known_paths() -> &'static [&'static str] {
        KNOWN_PATHS
    }

    /// Current effective snapshot (cheap `Arc` clone; never blocks writers
    /// for longer than the pointer swap).
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub fn snapshot(&self) -> Arc<SettingsSnapshot> {
        self.snapshot
            .read()
            .expect("settings snapshot lock poisoned")
            .clone()
    }

    /// Optional delivery compares the ORIGINAL allocation under the same read
    /// guard through its pure consuming action. Never take the writer/inner or
    /// credential gates here; writers release P metadata before snapshot.write.
    pub(crate) fn with_original_snapshot<T>(
        &self,
        original: &Arc<SettingsSnapshot>,
        action: impl FnOnce(bool) -> T,
    ) -> T {
        let guard = self.snapshot.try_read();
        let current = guard
            .as_ref()
            .is_ok_and(|value| Arc::ptr_eq(value, original));
        action(current)
    }

    #[cfg(test)]
    pub(crate) fn context_hold_snapshot_for_test(&self, action: impl FnOnce()) {
        let _guard = self.snapshot.write().unwrap();
        action();
    }

    /// Effective JSON value for a dotted wire path (see
    /// [`SettingsSnapshot::get`]).
    pub fn get(&self, path: &str) -> Option<Value> {
        self.snapshot().get(path)
    }

    /// Origin of a dotted wire path, or `None` when unknown.
    pub fn origin(&self, path: &str) -> Option<SettingOrigin> {
        self.snapshot().origin(path)
    }

    /// Subscribe to changed-key notifications from `apply`/`reload`.
    pub fn subscribe(&self) -> watch::Receiver<SettingsChanged> {
        self.tx.subscribe()
    }

    /// Identity of the most recent self-written file content, if any.
    #[cfg(test)]
    pub(crate) fn write_stamp(&self) -> Option<WriteStamp> {
        self.inner
            .lock()
            .expect("settings registry lock poisoned")
            .recent_writes
            .back()
            .map(|(stamp, _)| *stamp)
    }

    /// Current self-write generation (0 until the first `apply` write).
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub fn generation(&self) -> u64 {
        self.inner
            .lock()
            .expect("settings registry lock poisoned")
            .generation
    }

    /// Whether `text` is byte-identical to any *recent* self-write (within
    /// [`SELF_WRITE_WINDOW`], across the last [`SELF_WRITE_HISTORY`] writes)
    /// — the file watcher uses this to suppress events for the daemon's own
    /// writes, including stale/coalesced reads of an earlier write-back.
    pub(crate) fn is_self_write(&self, text: &str) -> bool {
        let hash = content_hash(text);
        self.inner
            .lock()
            .expect("settings registry lock poisoned")
            .recent_writes
            .iter()
            .any(|(stamp, at)| stamp.content_hash == hash && at.elapsed() <= SELF_WRITE_WINDOW)
    }

    /// Pin a key to `value` at boot (env/CLI precedence layer). `flag` names
    /// the startup flag/env var for rejection messages (e.g. `--insecure`,
    /// `INTENTD_TCP_PORT`). The pin overrides the file value; while pinned,
    /// the key rejects [`SettingsRegistry::apply`]. The pin value is
    /// validated against the typed schema. Does not notify subscribers —
    /// pinning happens at boot, before anyone subscribes.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams` for an unknown setting path.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub fn pin(&self, path: &str, value: Value, flag: &str) -> Result<()> {
        self.pin_with_repository_write(path, value, flag, None)
    }

    /// Pin a boolean setting without requiring callers to construct a JSON value.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams` if `path` is unknown or not a boolean setting.
    pub fn pin_bool(&self, path: &str, value: bool, flag: &str) -> Result<()> {
        self.pin(path, Value::Bool(value), flag)
    }

    pub(crate) fn pin_with_repository_write(
        &self,
        path: &str,
        value: Value,
        flag: &str,
        write: Option<&RepositorySettingsWrite>,
    ) -> Result<()> {
        if !KNOWN_PATHS.contains(&path) {
            return Err(Error::InvalidParams(format!("unknown setting: {path}")));
        }
        let _writer = self.lock_writer();
        let mut inner = self.inner.lock().expect("settings registry lock poisoned");
        let mut json = file_json(&inner.file)?;
        for (pin_path, pin) in &inner.pins {
            json_set(&mut json, pin_path, pin.value.clone());
        }
        json_set(&mut json, path, value.clone());
        typed_from_json(json, path)?;
        let mut candidate = inner.clone();
        candidate.pins.insert(
            path.to_string(),
            Pin {
                value,
                flag: flag.to_string(),
            },
        );
        let snapshot = Arc::new(build_snapshot(&candidate)?);
        self.before_repository_publication(&snapshot, write, None)?;
        self.install(&mut inner, candidate);
        self.repository_published(&snapshot);
        *self
            .snapshot
            .write()
            .expect("settings snapshot lock poisoned") = snapshot;
        Ok(())
    }

    /// Validate `changes` (dotted wire path → JSON value) against the typed
    /// schema and validate the rendered TOML with the startup parser before
    /// atomically rewriting `config.toml` (temp file + rename) and publishing
    /// the new state. Preserves comments/layout — only touched keys change
    /// in the document. `Null` clears a key back to its
    /// schema default (the key is removed from the file). Unknown paths and
    /// pinned keys are rejected with [`Error::InvalidParams`] before anything
    /// mutates. Returns the changed-key notice (also broadcast to
    /// subscribers when non-empty).
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams` for an unknown setting path or an invalid value; `Error::Internal` if the atomic config rewrite fails.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub fn apply(&self, changes: &[(String, Value)]) -> Result<SettingsChanged> {
        self.apply_with_repository_write(changes, None, None)
    }

    pub(crate) fn apply_with_repository_write(
        &self,
        changes: &[(String, Value)],
        write: Option<&RepositorySettingsWrite>,
        auth: Option<&RepositoryWrite>,
    ) -> Result<SettingsChanged> {
        self.apply_inner(changes, write, auth, true)
    }

    /// Roll back a previously committed TOML batch after a post-commit hook
    /// failure, bypassing the forward-only `daemon.mode` transition guard so
    /// restoring the prior mode never fails atomic rollback.
    pub(crate) fn rollback_with_repository_write(
        &self,
        changes: &[(String, Value)],
        write: Option<&RepositorySettingsWrite>,
        auth: Option<&RepositoryWrite>,
    ) -> Result<SettingsChanged> {
        self.apply_inner(changes, write, auth, false)
    }

    fn apply_inner(
        &self,
        changes: &[(String, Value)],
        write: Option<&RepositorySettingsWrite>,
        auth: Option<&RepositoryWrite>,
        enforce_daemon_mode_transitions: bool,
    ) -> Result<SettingsChanged> {
        let _writer = self.lock_writer();
        let current = self.current();
        let (mut candidate, text, snapshot) =
            Self::validate_changes_inner(&current, changes, enforce_daemon_mode_transitions)?;
        self.before_repository_publication(&snapshot, write, auth)?;
        // The document write runs without `inner` held (see `writer`).
        let revision = self.write_document(&current, &text, false)?;
        candidate.record_write(&text);
        candidate.revision = revision;
        let mut inner = self.inner.lock().expect("settings registry lock poisoned");
        self.install(&mut inner, candidate);
        self.repository_published(&snapshot);
        Ok(self.publish_snapshot(snapshot, inner.generation))
    }

    /// Remember a first WSS allocation while the caller retains all bound
    /// sockets. `expected` must be this registry's current, unassigned snapshot
    /// used to choose the bind policy. Any intervening registry mutation or
    /// on-disk edit observed at the final pre-rename check rejects the assignment
    /// instead of overwriting user intent. External editors do not hold the
    /// registry lock: a write in the final check-to-rename window can still race.
    ///
    /// This synchronous operation atomically writes the config and installs its
    /// snapshot without notifying subscribers or invoking runtime hooks. The
    /// self-write guard suppresses the watcher event; a later reload of the same
    /// file also sees no change. The listener caller owns readiness/publication
    /// and must drop its sockets on error. Startup overrides (including the
    /// composition root's ephemeral port-zero test seam) must not call this.
    ///
    /// # Errors
    ///
    /// Returns an error for a stale/assigned snapshot, an invalid port, an
    /// external edit, or a failed read/write. Registry state stays unchanged.
    ///
    /// # Panics
    ///
    /// Panics if a registry lock is poisoned.
    pub fn persist_selected_ws_api_port(
        &self,
        expected: &Arc<SettingsSnapshot>,
        port: u16,
    ) -> Result<()> {
        let _writer = self.lock_writer();
        let current = self.current();
        if !Arc::ptr_eq(expected, &self.snapshot())
            || expected.ws_api_port_policy() != WsApiPortPolicy::Unassigned
        {
            return Err(Error::InvalidParams(
                "WSS port assignment changed while binding; discard the listeners and retry with current settings".into(),
            ));
        }
        let changes = [("server.wsApi.port".to_string(), Value::from(port))];
        let (mut candidate, text, snapshot) = Self::validate_changes(&current, &changes)?;
        let revision = self.write_document(&current, &text, true)?;
        candidate.record_write(&text);
        candidate.revision = revision;
        let mut inner = self.inner.lock().expect("settings registry lock poisoned");
        self.install(&mut inner, candidate);
        *self
            .snapshot
            .write()
            .expect("settings snapshot lock poisoned") = snapshot;
        Ok(())
    }

    /// Check a mixed settings batch before secret I/O without adopting or
    /// publishing anything. `apply` validates again under its own lock: this
    /// preflight is not a reservation across an awaited secret-store write.
    pub(crate) fn validate(&self, changes: &[(String, Value)]) -> Result<()> {
        let inner = self.inner.lock().expect("settings registry lock poisoned");
        Self::validate_changes(&inner, changes).map(|_| ())
    }

    fn validate_changes(
        inner: &Inner,
        changes: &[(String, Value)],
    ) -> Result<(Inner, String, Arc<SettingsSnapshot>)> {
        Self::validate_changes_inner(inner, changes, true)
    }

    fn validate_changes_inner(
        inner: &Inner,
        changes: &[(String, Value)],
        enforce_daemon_mode_transitions: bool,
    ) -> Result<(Inner, String, Arc<SettingsSnapshot>)> {
        for (path, _) in changes {
            if !KNOWN_PATHS.contains(&path.as_str()) {
                return Err(Error::InvalidParams(format!("unknown setting: {path}")));
            }
            if let Some(pin) = inner.pins.get(path) {
                return Err(Error::InvalidParams(format!(
                    "{path} is overridden by startup flag {} and cannot be changed \
                     while the daemon is running",
                    pin.flag
                )));
            }
        }

        // Validate the full batch against the typed schema before mutating
        // anything (per-change deserialization attributes errors to the key).
        // `Null` removes the key from the candidate tree (rather than setting
        // an explicit null) so `#[serde(default)]` restores the schema default
        // for optional AND non-optional keys alike.
        let mut json = file_json(&inner.file)?;
        let mut candidate = inner.clone();
        for (path, value) in changes {
            if value.is_null() {
                json_remove(&mut json, path);
            } else {
                json_set(&mut json, path, value.clone());
            }
            candidate.file = typed_from_json(json.clone(), path)?;
        }

        // Keep every edit local until encoding, startup validation, snapshot
        // construction, and the disk write succeed. Otherwise a later apply
        // could accidentally commit part of this failed batch.
        for (path, value) in changes {
            doc_set(&mut candidate.doc, path, value)?;
        }

        let text = candidate.doc.to_string();
        // Boot migrations apply settings before stripping captured legacy
        // keys, so use the same legacy-aware entry point as startup. Every
        // other unknown key, type error, and semantic failure stays strict.
        // Validate without adopting read-time normalization (for example,
        // dropping blank provider defaults). Keep the typed write values so
        // service responses and repeated-write comparisons stay consistent.
        SettingsFile::parse_str_with_legacy(&text).map_err(|e| match e {
            Error::InvalidInput(msg) => Error::InvalidParams(msg),
            other => other,
        })?;
        let snapshot = Arc::new(build_snapshot(&candidate)?);
        let touches_daemon_mode = changes
            .iter()
            .any(|(p, _)| p == intent_core::settings_file::DAEMON_MODE_SETTING);
        if enforce_daemon_mode_transitions && touches_daemon_mode {
            inner
                .file
                .daemon
                .mode
                .check_transition_to(snapshot.effective.daemon.mode)
                .map_err(|msg| Error::InvalidParams(msg.to_string()))?;
        }
        let touches_runner_work_dir = changes.iter().any(|(p, _)| p == "remoteAgents.workDir");
        let touches_worktrees_location = changes
            .iter()
            .any(|(p, _)| p == "workspace.worktreesLocation");
        if touches_runner_work_dir || touches_worktrees_location {
            validate_runner_work_dir_against_workspaces(&snapshot, touches_runner_work_dir)?;
        }
        if build_snapshot(inner)?.effective.source_control.gitlab
            != snapshot.effective.source_control.gitlab
            && snapshot
                .effective
                .source_control
                .gitlab
                .instance_base_url
                .is_some()
        {
            crate::source_control_auth_ops::repository_owner::logical_instance(
                &snapshot.effective.source_control.gitlab,
            )?;
        }
        Ok((candidate, text, snapshot))
    }

    /// Re-parse externally edited file `text` (strict schema) and adopt it as
    /// the new file layer. Pins keep overriding, so external edits to pinned
    /// keys never change effective values. On parse/validation errors the
    /// registry state is untouched — the caller (live-reload watcher) keeps
    /// last-good. Returns the changed-key notice (also broadcast to
    /// subscribers when non-empty).
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` if the config text is not valid TOML.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub fn reload(&self, text: &str) -> Result<SettingsChanged> {
        let prepared = self.prepare_repository_reload(text)?;
        self.publish_repository_reload(prepared, None)
    }

    pub(crate) fn prepare_repository_reload(
        &self,
        text: &str,
    ) -> Result<PreparedRepositorySettings> {
        self.prepare_repository_reload_at(text, self.snapshot())
    }

    pub(crate) fn prepare_repository_reload_at(
        &self,
        text: &str,
        expected: Arc<SettingsSnapshot>,
    ) -> Result<PreparedRepositorySettings> {
        self.prepare_reload(text, None, expected)
    }

    /// [`Self::prepare_repository_reload_at`] for a document another
    /// process wrote to this registry's store ([`Self::fetch_newer`]).
    /// Refused when the registry already holds that revision or a newer one.
    ///
    /// # Errors
    ///
    /// For a malformed document, a file-backed registry, a stale revision,
    /// or a snapshot that changed since `expected`.
    pub(crate) fn prepare_stored_reload_at(
        &self,
        stored: &StoredSettings,
        expected: Arc<SettingsSnapshot>,
    ) -> Result<PreparedRepositorySettings> {
        if self.store.is_none() {
            return Err(Error::Internal(
                "a file-backed settings registry reloads from its file".into(),
            ));
        }
        self.prepare_reload(&stored.text, Some(stored.revision), expected)
    }

    fn prepare_reload(
        &self,
        text: &str,
        revision: Option<u64>,
        expected: Arc<SettingsSnapshot>,
    ) -> Result<PreparedRepositorySettings> {
        let (mut doc, file) = parse_document(text)?;
        sync_normalized_compounds(&mut doc, &file)?;
        let inner = self.inner.lock().expect("settings registry lock poisoned");
        // A watcher captures this identity before reading the file. Preparing
        // older text against a snapshot published during that read would let a
        // later reload overwrite an already completed settings.update.
        if !Arc::ptr_eq(&expected, &self.snapshot()) {
            return Err(Error::Internal(
                "config snapshot changed after the reload was captured".into(),
            ));
        }
        if let Some(revision) = revision {
            if revision <= inner.revision {
                return Err(Error::Internal(format!(
                    "settings revision {revision} is not newer than the held {}",
                    inner.revision
                )));
            }
        }
        let mut candidate = inner.clone();
        candidate.file = file;
        candidate.doc = doc;
        candidate.source_text = text.to_string();
        candidate.recent_writes.clear();
        if let Some(revision) = revision {
            candidate.revision = revision;
        }
        let snapshot = Arc::new(build_snapshot(&candidate)?);
        let runner_changed =
            expected.effective.remote_agents.work_dir != snapshot.effective.remote_agents.work_dir;
        let worktrees_changed = expected.effective.workspace.worktrees_location
            != snapshot.effective.workspace.worktrees_location;
        if runner_changed || worktrees_changed {
            validate_runner_work_dir_against_workspaces(&snapshot, runner_changed)?;
        }
        if expected.effective.source_control.gitlab != snapshot.effective.source_control.gitlab
            && snapshot
                .effective
                .source_control
                .gitlab
                .instance_base_url
                .is_some()
        {
            crate::source_control_auth_ops::repository_owner::logical_instance(
                &snapshot.effective.source_control.gitlab,
            )?;
        }
        Ok(PreparedRepositorySettings {
            expected,
            candidate,
            snapshot,
            from_store: revision.is_some(),
        })
    }

    pub(crate) fn publish_repository_reload(
        &self,
        prepared: PreparedRepositorySettings,
        write: Option<&RepositorySettingsWrite>,
    ) -> Result<SettingsChanged> {
        // Another process's document never waits behind this process's
        // in-flight write (a store write can take the writer budget); the
        // follower retries at its next poll.
        let _writer =
            if prepared.from_store {
                match self.writer.try_lock() {
                    Ok(guard) => guard,
                    Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
                    Err(TryLockError::WouldBlock) => return Err(Error::Internal(
                        "a settings write is in flight; the newer stored revision is adopted next"
                            .into(),
                    )),
                }
            } else {
                self.lock_writer()
            };
        let mut inner = self.inner.lock().expect("settings registry lock poisoned");
        if !Arc::ptr_eq(&prepared.expected, &self.snapshot()) {
            return Err(Error::Internal(
                "prepared config snapshot changed before publication".into(),
            ));
        }
        // The watcher's startup catch-up can reread the exact current file.
        // Keep its snapshot identity: publishing a replacement would retire
        // admitted repository replies even though nothing changed. Validate
        // the original snapshot first so stale reloads cannot bypass pins/ABA.
        if prepared.candidate.revision < inner.revision {
            return Err(Error::Internal(
                "prepared settings revision is older than the held one".into(),
            ));
        }
        if prepared.candidate.source_text == inner.source_text {
            // Same text at a newer store revision: hold the newer revision
            // so the next write compares against it.
            inner.revision = prepared.candidate.revision;
            self.revision.store(inner.revision, Ordering::SeqCst);
            return Ok(SettingsChanged {
                generation: inner.generation,
                changed: BTreeSet::new(),
            });
        }
        self.before_repository_publication(&prepared.snapshot, write, None)?;
        self.install(&mut inner, prepared.candidate);
        self.repository_published(&prepared.snapshot);
        Ok(self.publish_snapshot(prepared.snapshot, inner.generation))
    }

    /// Install an already validated snapshot without fallible work after a
    /// successful config write.
    fn publish_snapshot(&self, new: Arc<SettingsSnapshot>, generation: u64) -> SettingsChanged {
        let old = self.snapshot();
        let changed: BTreeSet<String> = KNOWN_PATHS
            .iter()
            .filter(|p| {
                json_get(&old.effective_json, p) != json_get(&new.effective_json, p)
                    || (**p == "server.wsApi.port"
                        && old.ws_api_port_policy() != new.ws_api_port_policy())
            })
            .map(std::string::ToString::to_string)
            .collect();
        let notice = SettingsChanged {
            generation,
            changed,
        };
        *self
            .snapshot
            .write()
            .expect("settings snapshot lock poisoned") = new;
        if !notice.changed.is_empty() {
            self.tx.send_replace(notice.clone());
        }
        notice
    }
}

/// Build the read snapshot: file JSON ⊕ pins, typed re-parse, and per-key
/// origins (`flag` if pinned, `file` if present in the document, else
/// `default`).
/// Parse a settings document's text as a reload does: the TOML document
/// and its typed settings.
fn parse_document(text: &str) -> Result<(DocumentMut, SettingsFile)> {
    let doc: DocumentMut = text
        .parse()
        .map_err(|e| Error::InvalidInput(format!("invalid config.toml: {e}")))?;
    // An older client or editor may restore the retired batching key
    // after boot stripped it. Ignore it without relaxing other keys.
    let file = if doc_has_path(&doc, "agents.flushQueuedMessages") {
        let mut supported = doc.clone();
        doc_remove(&mut supported, "agents.flushQueuedMessages");
        SettingsFile::parse_str(&supported.to_string())?
    } else {
        SettingsFile::parse_str(text)?
    };
    Ok((doc, file))
}

/// The guest cap (`sharing.maxGuestsPerWorkspace`) a stored settings
/// document sets, for a write that reads the document itself
/// (`workspace.members.add` on an orchestrator tenant): the default before
/// the first write. No startup pin sets it, so the document alone decides.
///
/// # Errors
/// When the stored document does not parse.
pub(crate) fn stored_guest_cap(text: Option<&str>) -> Result<u32> {
    match text {
        None => Ok(SettingsFile::default().sharing.max_guests_per_workspace),
        // As the registry loads a stored document: legacy keys tolerated.
        Some(text) => Ok(SettingsFile::parse_str_with_legacy(text)?
            .0
            .sharing
            .max_guests_per_workspace),
    }
}

fn build_snapshot(inner: &Inner) -> Result<SettingsSnapshot> {
    let mut json = file_json(&inner.file)?;
    for (path, pin) in &inner.pins {
        json_set(&mut json, path, pin.value.clone());
    }
    let effective: SettingsFile = serde_json::from_value(json.clone())
        .map_err(|e| Error::Internal(format!("settings snapshot deserialize: {e}")))?;
    let mut origins = BTreeMap::new();
    for &path in KNOWN_PATHS {
        let origin = if inner.pins.contains_key(path) {
            SettingOrigin::Flag
        } else if doc_has_path(&inner.doc, path) {
            SettingOrigin::File
        } else {
            SettingOrigin::Default
        };
        origins.insert(path.to_string(), origin);
    }
    Ok(SettingsSnapshot {
        effective,
        effective_json: json,
        origins,
    })
}

/// Serialize the typed file to its nested camelCase JSON tree.
fn file_json(file: &SettingsFile) -> Result<Value> {
    serde_json::to_value(file).map_err(|e| Error::Internal(format!("settings serialize: {e}")))
}

/// Resolve the current process's home directory (`HOME`, falling back to
/// `USERPROFILE` on Windows) when it is an absolute path.
pub(crate) fn current_home_dir() -> Option<std::path::PathBuf> {
    #[cfg(windows)]
    let raw = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    #[cfg(not(windows))]
    let raw = std::env::var_os("HOME");
    raw.map(std::path::PathBuf::from)
        .filter(|h| h.is_absolute())
}

fn expand_abs_dir_with_home(
    raw: &str,
    home: Option<&std::path::Path>,
) -> Option<std::path::PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = match home.filter(|h| h.is_absolute()) {
        Some(h) => intent_core::expand_tilde_with(trimmed, h),
        None => std::path::PathBuf::from(trimmed),
    };
    path.is_absolute().then_some(path)
}

/// When `remoteAgents.workDir` is unset/empty and `workspace.worktreesLocation`
/// resolves to a plain absolute path, returns that parent directory (whose `w`
/// child is the implicit default runner work directory).
fn derived_runner_worktrees_parent(
    snapshot: &SettingsSnapshot,
    home: Option<&std::path::Path>,
) -> Option<std::path::PathBuf> {
    if crate::settings::remote_agents_work_dir(&snapshot.effective).is_some() {
        return None;
    }
    let raw = snapshot
        .effective
        .workspace
        .worktrees_location
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    intent_core::settings_file::resolve_remote_agents_work_dir(Some(raw), None, home)
        .ok()
        .flatten()
}

/// Validate `remoteAgents.workDir` and ensure it does not overlap the host's
/// local workspaces directory (`workspaces.root` pin, `workspace.worktreesLocation`,
/// or default `~/intent/workspaces`) in either direction, except for the
/// implicit `<workspace.worktreesLocation>/w` default derived when
/// `remoteAgents.workDir` is unset.
fn validate_runner_work_dir_against_workspaces(
    snapshot: &SettingsSnapshot,
    strict_runner_dir: bool,
) -> Result<()> {
    let home = current_home_dir();
    let runner_dir = match intent_core::settings_file::resolve_remote_agents_work_dir(
        crate::settings::remote_agents_work_dir(&snapshot.effective),
        snapshot.effective.workspace.worktrees_location.as_deref(),
        home.as_deref(),
    ) {
        Ok(dir) => dir,
        Err(err) if strict_runner_dir => return Err(err),
        Err(_) => None,
    };
    let Some(runner_dir) = runner_dir else {
        return Ok(());
    };
    let derived_wt_parent = derived_runner_worktrees_parent(snapshot, home.as_deref());
    let mut local_roots = Vec::new();
    if let Some(local_root) = effective_local_workspaces_root_with_home(snapshot, home.as_deref()) {
        local_roots.push(local_root);
    }
    // Even when `workspaces.root` is startup-pinned, also check an explicitly
    // configured absolute `workspace.worktreesLocation` so a latent overlap
    // cannot be persisted while the env var masks it.
    if let Some(configured_loc) = snapshot
        .effective
        .workspace
        .worktrees_location
        .as_deref()
        .and_then(|s| expand_abs_dir_with_home(s, home.as_deref()))
    {
        if !local_roots.contains(&configured_loc) {
            local_roots.push(configured_loc);
        }
    }
    for local_root in local_roots {
        if derived_wt_parent
            .as_deref()
            .is_some_and(|wt| intent_core::settings_file::paths_same_dir(&local_root, wt))
        {
            continue;
        }
        if intent_core::settings_file::paths_overlap(&runner_dir, &local_root) {
            return Err(Error::InvalidParams(format!(
                "remoteAgents.workDir ({}) must not overlap with the local workspaces \
                 directory ({}); choose separate sibling folders",
                runner_dir.display(),
                local_root.display(),
            )));
        }
    }
    Ok(())
}

/// Resolve the effective runner work directory from a settings snapshot,
/// checking both validity (absolute after tilde expansion, no NUL) and
/// non-overlap with the host's local workspaces directory (allowing the
/// implicit `<workspace.worktreesLocation>/w` default against that same
/// `worktreesLocation`).
///
/// # Errors
///
/// Returns `Error::InvalidParams` when `remoteAgents.workDir` is invalid or
/// overlaps the local workspaces directory.
pub fn resolve_runner_work_dir(
    snapshot: &SettingsSnapshot,
    home: Option<&std::path::Path>,
) -> Result<Option<std::path::PathBuf>> {
    let dir = intent_core::settings_file::resolve_remote_agents_work_dir(
        crate::settings::remote_agents_work_dir(&snapshot.effective),
        snapshot.effective.workspace.worktrees_location.as_deref(),
        home,
    )?;
    let derived_wt_parent = derived_runner_worktrees_parent(snapshot, home);
    if let (Some(ref runner), Some(local_root)) = (
        &dir,
        effective_local_workspaces_root_with_home(snapshot, home),
    ) {
        let allowed_default_child = derived_wt_parent
            .as_deref()
            .is_some_and(|wt| intent_core::settings_file::paths_same_dir(&local_root, wt));
        if !allowed_default_child && intent_core::settings_file::paths_overlap(runner, &local_root)
        {
            return Err(Error::InvalidParams(format!(
                "remoteAgents.workDir ({}) must not overlap with the local workspaces \
                 directory ({}); choose separate sibling folders",
                runner.display(),
                local_root.display(),
            )));
        }
    }
    Ok(dir)
}

/// Non-erroring mirror of [`resolve_runner_work_dir`] for observability and
/// defense-in-depth consumers (disk sampler, Storage Guard).
#[must_use]
pub fn try_runner_work_dir(
    snapshot: &SettingsSnapshot,
    home: Option<&std::path::Path>,
) -> Option<std::path::PathBuf> {
    intent_core::settings_file::resolve_remote_agents_work_dir(
        crate::settings::remote_agents_work_dir(&snapshot.effective),
        snapshot.effective.workspace.worktrees_location.as_deref(),
        home,
    )
    .ok()
    .flatten()
}

/// Resolve the effective local workspaces root for overlap checks from a
/// settings snapshot (never panics under the hermetic test guard).
fn effective_local_workspaces_root_with_home(
    snapshot: &SettingsSnapshot,
    home: Option<&std::path::Path>,
) -> Option<std::path::PathBuf> {
    if snapshot.origin("workspaces.root") == Some(SettingOrigin::Flag) {
        snapshot
            .effective
            .workspaces
            .root
            .as_deref()
            .and_then(|s| expand_abs_dir_with_home(s, home))
    } else {
        if let Some(dir) = snapshot
            .effective
            .workspace
            .worktrees_location
            .as_deref()
            .and_then(|s| expand_abs_dir_with_home(s, home))
        {
            return Some(dir);
        }
        crate::try_workspaces_provisioning_parent(false, "")
    }
}

/// Deserialize + range-validate a candidate JSON tree back into the typed
/// schema, attributing failures to the wire `path` being changed.
fn typed_from_json(json: Value, path: &str) -> Result<SettingsFile> {
    let typed: SettingsFile =
        serde_json::from_value(json).map_err(|e| Error::InvalidParams(format!("{path}: {e}")))?;
    typed.validate().map_err(|e| match e {
        Error::InvalidInput(msg) => Error::InvalidParams(msg),
        other => other,
    })?;
    Ok(typed)
}

/// Navigate a nested JSON tree by dotted path.
fn json_get<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = root;
    for seg in path.split('.') {
        cur = cur.as_object()?.get(seg)?;
    }
    Some(cur)
}

/// Set `value` at a dotted path in a nested JSON tree, creating intermediate
/// objects as needed.
fn json_set(root: &mut Value, path: &str, value: Value) {
    let segs: Vec<&str> = path.split('.').collect();
    let (last, parents) = segs.split_last().expect("dotted path is never empty");
    let mut cur = root;
    for seg in parents {
        if !cur.is_object() {
            *cur = Value::Object(serde_json::Map::new());
        }
        cur = cur
            .as_object_mut()
            .expect("just ensured object")
            .entry(seg.to_string())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
    }
    if !cur.is_object() {
        *cur = Value::Object(serde_json::Map::new());
    }
    cur.as_object_mut()
        .expect("just ensured object")
        .insert(last.to_string(), value);
}

/// Remove a dotted path from a nested JSON tree (no-op when absent). The
/// typed re-parse then restores the schema default via `#[serde(default)]`.
fn json_remove(root: &mut Value, path: &str) {
    let segs: Vec<&str> = path.split('.').collect();
    let (last, parents) = segs.split_last().expect("dotted path is never empty");
    let mut cur = root;
    for seg in parents {
        match cur.as_object_mut().and_then(|o| o.get_mut(*seg)) {
            Some(next) => cur = next,
            None => return,
        }
    }
    if let Some(obj) = cur.as_object_mut() {
        obj.remove(*last);
    }
}

/// Whether the raw TOML document explicitly contains a dotted path.
fn doc_has_path(doc: &DocumentMut, path: &str) -> bool {
    let mut item = doc.as_item();
    for seg in path.split('.') {
        match item.as_table_like().and_then(|t| t.get(seg)) {
            Some(next) => item = next,
            None => return false,
        }
    }
    true
}

/// String value of a dotted path in the raw document, when present.
fn doc_str(doc: &DocumentMut, path: &str) -> Option<String> {
    let mut item = doc.as_item();
    for seg in path.split('.') {
        item = item.as_table_like()?.get(seg)?;
    }
    item.as_str().map(str::to_string)
}

/// Sync the raw document with the parse-time legacy-compound normalization
/// (`SettingsFile` splits a compound `model.default` into the
/// `(defaultProvider, default)` pair and strips a `model.providerDefaults`
/// value's own map-key prefix). Without this, the document keeps the
/// compound while the typed file holds the split values, so
/// `model.defaultProvider` reports `origin: default` and `settings.reset`
/// on it no-ops — the inherited provider would reappear on the next load.
/// Only the IN-MEMORY document is rewritten; the user's file on disk stays
/// byte-identical until the next daemon-initiated write (which persists the
/// normalized form as a side effect).
fn sync_normalized_compounds(doc: &mut DocumentMut, file: &SettingsFile) -> Result<()> {
    if doc_str(doc, "model.default").is_some_and(|raw| raw.contains(':')) {
        let default = file
            .model
            .default
            .as_deref()
            .map_or(Value::Null, |m| Value::String(m.to_string()));
        doc_set(doc, "model.default", &default)?;
        let provider = file
            .model
            .default_provider
            .as_deref()
            .map_or(Value::Null, |p| Value::String(p.to_string()));
        doc_set(doc, "model.defaultProvider", &provider)?;
    }
    for (provider, bare) in &file.model.provider_defaults {
        let path = format!("model.providerDefaults.{provider}");
        if doc_str(doc, &path).is_some_and(|raw| raw != *bare) {
            doc_set(doc, &path, &Value::String(bare.clone()))?;
        }
    }
    // Normalization can also REMOVE an entry (own-prefix with a blank
    // remainder, e.g. `codex = "codex:"` reads as unset): drop the stale
    // document key so origin/reset agree with the typed file.
    let stale: Vec<String> = doc_table_keys(doc, "model.providerDefaults")
        .into_iter()
        .filter(|k| !file.model.provider_defaults.contains_key(k))
        .collect();
    for key in stale {
        doc_remove(doc, &format!("model.providerDefaults.{key}"));
    }
    Ok(())
}

/// Keys of a table-like value at a dotted path (empty when absent or not a
/// table).
fn doc_table_keys(doc: &DocumentMut, path: &str) -> Vec<String> {
    let mut item = doc.as_item();
    for seg in path.split('.') {
        match item.as_table_like().and_then(|t| t.get(seg)) {
            Some(next) => item = next,
            None => return Vec::new(),
        }
    }
    item.as_table_like()
        .map(|t| t.iter().map(|(k, _)| k.to_string()).collect())
        .unwrap_or_default()
}

/// Set a dotted path in the raw document to a JSON value, preserving all
/// other content (comments, layout, key order). `Null` removes the key.
/// Existing values are replaced in place so comments above the key survive;
/// missing intermediate tables are created implicitly (rendered as `[a.b]`
/// headers only when they hold values).
fn doc_set(doc: &mut DocumentMut, path: &str, value: &Value) -> Result<()> {
    if value.is_null() {
        doc_remove(doc, path);
        return Ok(());
    }
    let segs: Vec<&str> = path.split('.').collect();
    let (last, parents) = segs.split_last().expect("dotted path is never empty");
    let mut item = doc.as_item_mut();
    for seg in parents {
        let parent_is_inline = item.is_inline_table();
        let table = item.as_table_like_mut().ok_or_else(|| {
            Error::Internal(format!("config.toml: parent of `{path}` is not a table"))
        })?;
        if table.get(seg).is_none() {
            let child = if parent_is_inline {
                toml_edit::Item::Value(toml_edit::InlineTable::new().into())
            } else {
                let mut t = toml_edit::Table::new();
                t.set_implicit(true);
                toml_edit::Item::Table(t)
            };
            table.insert(seg, child);
        }
        item = table.get_mut(seg).expect("present or just inserted");
    }
    let table = item.as_table_like_mut().ok_or_else(|| {
        Error::Internal(format!("config.toml: parent of `{path}` is not a table"))
    })?;
    let new_item = toml_edit::Item::Value(json_to_toml_value(value)?);
    match table.get_mut(last) {
        // Replace the value in place: the existing key (and any comment
        // attached above it) is untouched.
        Some(existing) => *existing = new_item,
        None => {
            table.insert(last, new_item);
        }
    }
    Ok(())
}

/// Remove a dotted path from the raw document (no-op when absent).
fn doc_remove(doc: &mut DocumentMut, path: &str) {
    let segs: Vec<&str> = path.split('.').collect();
    let (last, parents) = segs.split_last().expect("dotted path is never empty");
    let mut item = doc.as_item_mut();
    for seg in parents {
        match item.as_table_like_mut().and_then(|t| t.get_mut(seg)) {
            Some(next) => item = next,
            None => return,
        }
    }
    if let Some(table) = item.as_table_like_mut() {
        table.remove(last);
    }
}

/// Convert a (non-null) JSON value to a TOML value for the document.
fn json_to_toml_value(value: &Value) -> Result<toml_edit::Value> {
    Ok(match value {
        Value::Null => {
            return Err(Error::Internal(
                "null cannot be encoded in TOML".to_string(),
            ))
        }
        Value::Bool(b) => (*b).into(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.into()
            } else if let Some(f) = n.as_f64() {
                f.into()
            } else {
                return Err(Error::InvalidParams(format!(
                    "number out of TOML range: {n}"
                )));
            }
        }
        Value::String(s) => s.as_str().into(),
        Value::Array(items) => {
            let mut arr = toml_edit::Array::new();
            for item in items {
                arr.push(json_to_toml_value(item)?);
            }
            arr.into()
        }
        Value::Object(map) => {
            let mut table = toml_edit::InlineTable::new();
            for (key, val) in map {
                table.insert(key.as_str(), json_to_toml_value(val)?);
            }
            table.into()
        }
    })
}

/// Crash-safe file replacement: write to a unique temp file in the same
/// directory, fsync, then rename over the target. Readers only ever observe
/// the old or the new complete content. With `expected`, refuse when the
/// file no longer holds exactly that text just before the rename.
fn atomic_write_checked(path: &Path, text: &str, expected: Option<&str>) -> Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| Error::Internal(format!("config path has no parent: {}", path.display())))?;
    std::fs::create_dir_all(dir).map_err(|e| {
        Error::Internal(format!(
            "could not create config directory {}: {e}",
            dir.display()
        ))
    })?;
    let tmp = dir.join(format!(".config.toml.tmp.{}", uuid::Uuid::new_v4()));
    let write = || -> std::io::Result<()> {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        // Recheck immediately before rename, including edits made while the
        // candidate was being written. The registry lock serializes API edits;
        // arbitrary external editors do not participate in that lock.
        if let Some(expected) = expected {
            if std::fs::read_to_string(path)? != expected {
                return Err(std::io::Error::other(
                    "config.toml changed while selecting the WSS port; reload settings and retry",
                ));
            }
        }
        std::fs::rename(&tmp, path)?;
        // Best-effort directory fsync so the rename itself is durable across
        // a crash/power loss (without it some filesystems may surface the old
        // file). Failures are ignored: not all platforms support fsync on a
        // directory handle, and the data file itself is already synced.
        if let Ok(d) = std::fs::File::open(dir) {
            let _ = d.sync_all();
        }
        Ok(())
    };
    write().map_err(|e| {
        std::fs::remove_file(&tmp).ok();
        Error::Internal(format!("could not write config {}: {e}", path.display()))
    })
}

/// Content hash used by the self-write guard (identity within one process).
fn content_hash(text: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut hasher);
    hasher.finish()
}

/// The default document text, for tests outside this module.
#[cfg(test)]
pub(crate) fn tests_default_template() -> &'static str {
    intent_core::settings_file::DEFAULT_CONFIG_TEMPLATE
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::DEFAULT_CONFIG_TEMPLATE;
    use serde_json::json;

    fn temp_config(contents: Option<&str>) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        if let Some(text) = contents {
            std::fs::write(&path, text).expect("seed config");
        }
        (dir, path)
    }

    fn set(path: &str, value: Value) -> Vec<(String, Value)> {
        vec![(path.to_string(), value)]
    }

    #[test]
    fn legacy_port_is_preserved_without_selecting_the_connection_port() {
        let (_dir, path) = temp_config(Some("[server]\nport = 5182\n"));
        let reg = SettingsRegistry::load(&path).unwrap();
        assert_eq!(reg.get("server.port"), Some(json!(5182)));
        assert_eq!(
            reg.snapshot().ws_api_port_policy(),
            WsApiPortPolicy::Unassigned
        );

        reg.apply(&set("server.wsApi.port", json!(5182))).unwrap();
        reg.apply(&set("server.port", json!(6200))).unwrap();
        assert_eq!(
            reg.snapshot().ws_api_port_policy(),
            WsApiPortPolicy::Fixed(5182)
        );
        let reloaded = SettingsRegistry::load(&path).unwrap();
        assert_eq!(reloaded.get("server.port"), Some(json!(6200)));
        assert_eq!(reloaded.get("server.wsApi.port"), Some(json!(5182)));
        assert_eq!(
            reloaded.snapshot().ws_api_port_policy(),
            WsApiPortPolicy::Fixed(5182)
        );

        reloaded.apply(&set("server.port", Value::Null)).unwrap();
        assert_eq!(reloaded.get("server.port"), Some(json!(5181)));
        assert_eq!(
            reloaded.snapshot().ws_api_port_policy(),
            WsApiPortPolicy::Fixed(5182)
        );
    }

    #[test]
    fn ws_port_generated_config_is_unassigned_but_explicit_default_is_fixed() {
        let (_dir, path) = temp_config(None);
        let reg = SettingsRegistry::load(&path).unwrap();
        assert_eq!(reg.get("server.wsApi.port"), Some(json!(5181)));
        assert_eq!(
            reg.origin("server.wsApi.port"),
            Some(SettingOrigin::Default)
        );
        assert!(!reg.snapshot().effective.server.ws_api.enabled);

        let (_dir, path) = temp_config(Some("[server.wsApi]\nport = 5181\n"));
        let reg = SettingsRegistry::load(&path).unwrap();
        assert_eq!(reg.origin("server.wsApi.port"), Some(SettingOrigin::File));
    }

    #[test]
    fn ws_port_reset_and_explicit_default_notify_even_without_numeric_change() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).unwrap();
        let mut rx = reg.subscribe();
        let change = reg.apply(&set("server.wsApi.port", json!(5181))).unwrap();
        assert!(change.changed.contains("server.wsApi.port"));
        assert!(rx.has_changed().unwrap());
        rx.borrow_and_update();
        let change = reg.apply(&set("server.wsApi.port", Value::Null)).unwrap();
        assert!(change.changed.contains("server.wsApi.port"));
        assert_eq!(
            reg.origin("server.wsApi.port"),
            Some(SettingOrigin::Default)
        );
        assert!(rx.has_changed().unwrap());
    }

    #[test]
    fn ws_port_assignment_is_durable_comment_preserving_and_silent() {
        for port in [5181, 5183, 65535] {
            let seed = "# my config\n[server.wsApi]\n# choose on first enable\nenabled = true\n";
            let (_dir, path) = temp_config(Some(seed));
            let reg = SettingsRegistry::load(&path).unwrap();
            let before = reg.snapshot();
            assert_eq!(before.ws_api_port_policy(), WsApiPortPolicy::Unassigned);
            let rx = reg.subscribe();
            reg.persist_selected_ws_api_port(&before, port).unwrap();
            assert_eq!(
                reg.snapshot().ws_api_port_policy(),
                WsApiPortPolicy::Fixed(port)
            );
            assert_eq!(reg.origin("server.wsApi.port"), Some(SettingOrigin::File));
            let text = std::fs::read_to_string(&path).unwrap();
            assert!(text.contains("# my config"));
            assert!(text.contains("# choose on first enable"));
            assert!(reg.is_self_write(&text));
            assert!(
                !rx.has_changed().unwrap(),
                "assignment must not restart listeners"
            );
            assert!(matches!(
                crate::config_watcher::process_config_change(&reg),
                crate::config_watcher::ReloadOutcome::SelfWrite
            ));
            assert!(reg.reload(&text).unwrap().changed.is_empty());
            assert!(!rx.has_changed().unwrap());
            let fresh = SettingsRegistry::load(&path).unwrap();
            assert_eq!(
                fresh.snapshot().ws_api_port_policy(),
                WsApiPortPolicy::Fixed(port)
            );
            assert!(reg.persist_selected_ws_api_port(&before, port).is_err());
        }
    }

    #[test]
    fn ws_port_assignment_rejects_explicit_choices_and_startup_pins() {
        for seed in ["", "[server.wsApi]\nport = 5181\n"] {
            let (_dir, path) = temp_config(Some(seed));
            let reg = SettingsRegistry::load(&path).unwrap();
            if !seed.is_empty() {
                assert_eq!(
                    reg.snapshot().ws_api_port_policy(),
                    WsApiPortPolicy::Fixed(5181)
                );
                assert!(reg
                    .persist_selected_ws_api_port(&reg.snapshot(), 5182)
                    .is_err());
            }
            reg.pin("server.wsApi.port", json!(7000), "INTENTD_TCP_PORT")
                .unwrap();
            assert_eq!(
                reg.snapshot().ws_api_port_policy(),
                WsApiPortPolicy::Fixed(7000)
            );
            assert!(reg
                .persist_selected_ws_api_port(&reg.snapshot(), 5182)
                .is_err());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), seed);
        }
    }

    #[test]
    fn ws_port_assignment_rejects_stale_snapshots_including_reset_and_pin() {
        for edit in [0, 1, 2, 3] {
            let (_dir, path) = temp_config(Some(""));
            let reg = SettingsRegistry::load(&path).unwrap();
            let before = reg.snapshot();
            match edit {
                0 => {
                    reg.apply(&set("server.wsApi.port", json!(5181))).unwrap();
                }
                1 => {
                    reg.apply(&set("server.wsApi.port", json!(6000))).unwrap();
                    reg.apply(&set("server.wsApi.port", Value::Null)).unwrap();
                }
                2 => {
                    reg.pin("server.wsApi.port", json!(7000), "INTENTD_TCP_PORT")
                        .unwrap();
                }
                _ => {
                    reg.apply(&set("server.wsApi.enabled", json!(false)))
                        .unwrap();
                }
            }
            let current = reg.snapshot();
            let text = std::fs::read_to_string(&path).unwrap();
            assert!(reg.persist_selected_ws_api_port(&before, 5182).is_err());
            assert!(Arc::ptr_eq(&current, &reg.snapshot()));
            assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        }
    }

    #[test]
    fn ws_port_assignment_preserves_unreloaded_external_edits_and_errors() {
        for text in [
            "[server.wsApi]\nport = 5181\n",
            "# edited comment\n",
            "[server.wsApi]\nport = 'broken'\n",
        ] {
            let (_dir, path) = temp_config(Some(""));
            let reg = SettingsRegistry::load(&path).unwrap();
            let before = reg.snapshot();
            std::fs::write(&path, text).unwrap();
            assert!(reg.persist_selected_ws_api_port(&before, 5182).is_err());
            assert!(Arc::ptr_eq(&before, &reg.snapshot()));
            assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
            assert_eq!(reg.generation(), 0);
        }
    }

    #[test]
    fn ws_port_assignment_rejects_missing_file_and_invalid_ports_without_changes() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).unwrap();
        let before = reg.snapshot();
        let rx = reg.subscribe();
        for port in [0, 80, 1023] {
            assert!(reg.persist_selected_ws_api_port(&before, port).is_err());
            assert_apply_unchanged(&reg, &before, "", 0, None, &rx);
        }
        std::fs::remove_file(&path).unwrap();
        assert!(reg.persist_selected_ws_api_port(&before, 5182).is_err());
        assert!(!path.exists());
        assert!(Arc::ptr_eq(&before, &reg.snapshot()));
        assert!(!rx.has_changed().unwrap());
    }

    #[test]
    fn ws_port_assignments_are_per_config_and_reset_is_deliberate() {
        let (_a, a) = temp_config(Some(""));
        let (_b, b) = temp_config(Some(""));
        let first = SettingsRegistry::load(&a).unwrap();
        let second = SettingsRegistry::load(&b).unwrap();
        assert!(second
            .persist_selected_ws_api_port(&first.snapshot(), 5182)
            .is_err());
        first
            .persist_selected_ws_api_port(&first.snapshot(), 5181)
            .unwrap();
        second
            .persist_selected_ws_api_port(&second.snapshot(), 5182)
            .unwrap();
        first
            .apply(&set("server.wsApi.enabled", json!(true)))
            .unwrap();
        first
            .apply(&set("server.wsApi.enabled", json!(false)))
            .unwrap();
        assert_eq!(
            first.snapshot().ws_api_port_policy(),
            WsApiPortPolicy::Fixed(5181)
        );
        first.apply(&set("server.wsApi.port", json!(6000))).unwrap();
        assert_eq!(
            first.snapshot().ws_api_port_policy(),
            WsApiPortPolicy::Fixed(6000)
        );
        first.apply(&set("server.wsApi.port", Value::Null)).unwrap();
        assert_eq!(
            first.snapshot().ws_api_port_policy(),
            WsApiPortPolicy::Unassigned
        );
        first
            .persist_selected_ws_api_port(&first.snapshot(), 5183)
            .unwrap();
        assert_eq!(
            SettingsRegistry::load(&b)
                .unwrap()
                .snapshot()
                .ws_api_port_policy(),
            WsApiPortPolicy::Fixed(5182)
        );
    }

    #[test]
    fn ws_port_assignment_write_failure_keeps_state_and_cleans_temp_file() {
        let (dir, path) = temp_config(Some("# retained\n"));
        let reg = SettingsRegistry::load(&path).unwrap();
        let before = reg.snapshot();
        let rx = reg.subscribe();
        let saved = dir.path().join("saved.toml");
        std::fs::rename(&path, &saved).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(reg.persist_selected_ws_api_port(&before, 5182).is_err());
        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(&saved, &path).unwrap();
        assert_apply_unchanged(&reg, &before, "# retained\n", 0, None, &rx);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        reg.persist_selected_ws_api_port(&before, 5183).unwrap();
        assert_eq!(
            reg.snapshot().ws_api_port_policy(),
            WsApiPortPolicy::Fixed(5183)
        );
    }

    #[test]
    fn ws_port_assignment_has_only_one_winner() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).unwrap();
        let before = reg.snapshot();
        let barrier = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            let a = scope.spawn(|| {
                barrier.wait();
                reg.persist_selected_ws_api_port(&before, 5181)
            });
            let b = scope.spawn(|| {
                barrier.wait();
                reg.persist_selected_ws_api_port(&before, 5182)
            });
            (a.join().unwrap(), b.join().unwrap())
        });
        assert_ne!(results.0.is_ok(), results.1.is_ok());
        let port = if results.0.is_ok() { 5181 } else { 5182 };
        assert_eq!(
            reg.snapshot().ws_api_port_policy(),
            WsApiPortPolicy::Fixed(port)
        );
        assert_eq!(
            SettingsRegistry::load(&path)
                .unwrap()
                .snapshot()
                .ws_api_port_policy(),
            WsApiPortPolicy::Fixed(port)
        );
        assert_eq!(reg.generation(), 1);
    }

    #[test]
    fn ws_port_assignment_tracks_exact_source_across_normalization_and_reload() {
        // Loading normalizes this compound in the TOML document. The disk
        // comparison must still use the original bytes, not the normalized doc.
        let (_dir, path) = temp_config(Some("[model]\ndefault = 'claude-code:model-id'\n"));
        let reg = SettingsRegistry::load(&path).unwrap();
        reg.persist_selected_ws_api_port(&reg.snapshot(), 5182)
            .unwrap();
        let text = "# deliberate reset\n[server.wsApi]\n# port removed\n";
        std::fs::write(&path, text).unwrap();
        assert!(reg
            .reload(text)
            .unwrap()
            .changed
            .contains("server.wsApi.port"));
        reg.persist_selected_ws_api_port(&reg.snapshot(), 5183)
            .unwrap();
        assert!(std::fs::read_to_string(&path)
            .unwrap()
            .contains("# deliberate reset"));
    }

    #[test]
    fn desktop_control_persists_resets_and_reloads() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).unwrap();
        let key = "agentFeatures.desktopControl";
        assert_eq!(reg.get(key), Some(json!(true)));
        reg.apply(&set(key, json!(false))).unwrap();
        assert_eq!(reg.get(key), Some(json!(false)));
        assert_eq!(
            SettingsRegistry::load(&path).unwrap().get(key),
            Some(json!(false))
        );
        let before = std::fs::read_to_string(&path).unwrap();
        assert!(reg.apply(&set(key, json!("false"))).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
        reg.apply(&set(key, Value::Null)).unwrap();
        assert_eq!(reg.get(key), Some(json!(true)));
        assert_eq!(reg.origin(key), Some(SettingOrigin::Default));
        assert_eq!(
            SettingsRegistry::load(&path).unwrap().get(key),
            Some(json!(true))
        );
        reg.reload("[agentFeatures]\ndesktopControl = false\n")
            .unwrap();
        assert_eq!(reg.get(key), Some(json!(false)));
        reg.reload("[agentFeatures]\n").unwrap();
        assert_eq!(reg.get(key), Some(json!(true)));
    }

    #[test]
    fn fast_mode_persistence_atomic_validation_and_reset() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).unwrap();
        assert_eq!(reg.get("providers.fastMode"), Some(json!({})));
        let prefs = json!({"claude-code":true,"codex":false});
        reg.apply(&set("providers.fastMode", prefs.clone()))
            .unwrap();
        assert_eq!(
            SettingsRegistry::load(&path)
                .unwrap()
                .get("providers.fastMode"),
            Some(prefs.clone())
        );
        let before = std::fs::read_to_string(&path).unwrap();
        for invalid in [
            json!([]),
            json!(true),
            json!({"codex":"on"}),
            json!({"codex":null}),
            json!({"claude":true}),
            json!({"auggie":false}),
            json!({"unknown":true}),
            json!({"auggie@p1":true}),
            json!({"codex@":true}),
            json!({"codex@Work":true}),
            json!({"Codex@p1":true}),
            json!({"codex@p1@p2":true}),
            json!({"claude-code@ p1":true}),
        ] {
            assert!(reg
                .apply(&[
                    ("git.autoCommit".into(), json!(false)),
                    ("providers.fastMode".into(), invalid)
                ])
                .is_err());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
            assert_eq!(reg.get("providers.fastMode"), Some(prefs.clone()));
        }
        assert!(reg
            .apply(&set("providers.fastMode.codex", json!(true)))
            .is_err());
        // Named-profile references of Fast mode capable bases are keys too.
        let with_profiles = json!({"claude-code":true,"claude-code@p1":false,"codex@work-2":true});
        reg.apply(&set("providers.fastMode", with_profiles.clone()))
            .unwrap();
        assert_eq!(
            SettingsRegistry::load(&path)
                .unwrap()
                .get("providers.fastMode"),
            Some(with_profiles)
        );
        reg.apply(&set("providers.fastMode", Value::Null)).unwrap();
        assert_eq!(reg.get("providers.fastMode"), Some(json!({})));
        assert_eq!(
            reg.origin("providers.fastMode"),
            Some(SettingOrigin::Default)
        );
        assert!(!std::fs::read_to_string(&path).unwrap().contains("fastMode"));
        let changed = reg.reload("[providers.fastMode]\ncodex = true\n").unwrap();
        assert!(changed.changed.contains("providers.fastMode"));
        assert_eq!(reg.get("providers.fastMode"), Some(json!({"codex":true})));
        assert!(reg
            .reload("[providers.fastMode]\ncodex = \"yes\"\n")
            .is_err());
        assert_eq!(reg.get("providers.fastMode"), Some(json!({"codex":true})));
    }

    #[test]
    fn provider_order_persistence_atomic_validation_and_reset() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).unwrap();
        assert_eq!(reg.get("providers.order"), Some(json!([])));
        let order = json!(["codex", "claude-code", "future-provider"]);
        reg.apply(&set("providers.order", order.clone())).unwrap();
        assert_eq!(
            SettingsRegistry::load(&path)
                .unwrap()
                .get("providers.order"),
            Some(order.clone())
        );
        let before = std::fs::read_to_string(&path).unwrap();
        for invalid in [
            json!({}),
            json!(true),
            json!("codex"),
            json!([123]),
            json!([""]),
            json!(["  "]),
            json!([" codex"]),
            json!(["codex@work"]),
            json!(["codex", "claude-code", "codex"]),
        ] {
            assert!(reg
                .apply(&[
                    ("git.autoCommit".into(), json!(false)),
                    ("providers.order".into(), invalid),
                ])
                .is_err());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
            assert_eq!(reg.get("providers.order"), Some(order.clone()));
        }
        reg.apply(&set("providers.order", Value::Null)).unwrap();
        assert_eq!(reg.get("providers.order"), Some(json!([])));
        assert_eq!(reg.origin("providers.order"), Some(SettingOrigin::Default));
        assert!(!std::fs::read_to_string(&path).unwrap().contains("order"));
        let changed = reg
            .reload("[providers]\norder = [\"opencode\", \"codex\"]\n")
            .unwrap();
        assert!(changed.changed.contains("providers.order"));
        assert_eq!(
            reg.get("providers.order"),
            Some(json!(["opencode", "codex"]))
        );
        assert!(reg
            .reload("[providers]\norder = [\"codex\", \"codex\"]\n")
            .is_err());
        assert_eq!(
            reg.get("providers.order"),
            Some(json!(["opencode", "codex"]))
        );
    }

    #[test]
    fn missing_file_inits_template_with_default_effective_values() {
        let (_dir, path) = temp_config(None);
        let reg = SettingsRegistry::load(&path).expect("load inits");
        assert_eq!(
            std::fs::read_to_string(&path).expect("file written"),
            DEFAULT_CONFIG_TEMPLATE
        );
        assert_eq!(reg.get("git.autoCommit"), Some(json!(true)));
        assert_eq!(reg.get("server.wsApi.port"), Some(json!(5181)));
        assert!(!reg.snapshot().effective.server.ws_api.enabled);
    }

    #[test]
    fn every_known_path_resolves_in_the_effective_tree() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        for p in SettingsRegistry::known_paths() {
            assert!(reg.get(p).is_some(), "known path `{p}` must resolve");
            assert!(reg.origin(p).is_some(), "known path `{p}` must have origin");
        }
    }

    #[test]
    fn excluded_keys_are_unknown_to_the_registry() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        for p in [
            "linear.token",
            "server.auth.token",
            "mcp.servers",
            "workspace.changeHistory",
            "workspaceInitializer.state",
            "hardwareConsole.state",
            "providerSwitch.state",
            "setupScriptBanner.state",
            "repos.known",
            "endUserRules",
            "permissions.rules",
            "userRules",
            "workspaceRules",
            "model.workspaceOverrides",
        ] {
            assert_eq!(reg.get(p), None, "`{p}` must be unknown");
            assert_eq!(reg.origin(p), None, "`{p}` must have no origin");
            let err = reg.apply(&set(p, json!(true))).unwrap_err();
            assert!(matches!(err, Error::InvalidParams(_)), "{p}: {err}");
        }
    }

    #[test]
    #[expect(clippy::float_cmp)] // asserting exact literals round-tripped through config parsing
    fn precedence_is_default_then_file_then_flag() {
        let (_dir, path) = temp_config(Some("[server.wsApi]\nenabled = true\nport = 6000\n"));
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.pin("server.wsApi.port", json!(7000), "INTENTD_TCP_PORT")
            .expect("pin");

        // default layer: key absent from file and unpinned
        assert_eq!(reg.get("notifications.volume"), Some(json!(0.5)));
        assert_eq!(
            reg.origin("notifications.volume"),
            Some(SettingOrigin::Default)
        );
        // file layer
        assert_eq!(reg.get("server.wsApi.enabled"), Some(json!(true)));
        assert_eq!(
            reg.origin("server.wsApi.enabled"),
            Some(SettingOrigin::File)
        );
        // flag layer beats the file value 6000
        assert_eq!(reg.get("server.wsApi.port"), Some(json!(7000)));
        assert_eq!(reg.origin("server.wsApi.port"), Some(SettingOrigin::Flag));

        // typed accessors see the same layering
        let snap = reg.snapshot();
        assert!(snap.effective.server.ws_api.enabled);
        assert_eq!(snap.effective.server.ws_api.port, 7000);
        assert_eq!(snap.effective.notifications.volume, 0.5);
    }

    #[test]
    fn pinned_key_rejects_apply_with_flag_message() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.pin("server.wsApi.enabled", json!(true), "--insecure")
            .expect("pin");
        let err = reg
            .apply(&set("server.wsApi.enabled", json!(false)))
            .unwrap_err();
        match err {
            Error::InvalidParams(msg) => {
                assert!(msg.contains("overridden by startup flag"), "{msg}");
                assert!(msg.contains("--insecure"), "{msg}");
            }
            other => panic!("expected InvalidParams, got {other}"),
        }
        // nothing changed, and the pin still wins
        assert_eq!(reg.get("server.wsApi.enabled"), Some(json!(true)));
    }

    #[test]
    fn pin_validates_against_the_schema() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        assert!(reg.pin("server.wsApi.port", json!(80), "--port").is_err());
        assert!(reg.pin("bogus.key", json!(1), "--bogus").is_err());
        assert_eq!(reg.get("server.wsApi.port"), Some(json!(5181)));
    }

    #[test]
    fn apply_validates_types_ranges_and_unknown_keys() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        for (p, v) in [
            ("git.autoCommit", json!("yes")),
            ("server.wsApi.port", json!(80)),
            ("notifications.volume", json!(2.0)),
            ("logging.level", json!("verbose")),
            ("agents.maxConcurrent", json!(500)),
        ] {
            let err = reg.apply(&set(p, v)).unwrap_err();
            assert!(matches!(err, Error::InvalidParams(_)), "{p}: {err}");
        }
        let err = reg.apply(&set("no.such.key", json!(1))).unwrap_err();
        assert!(err.to_string().contains("unknown setting"), "{err}");
        // failed applies never touched the file
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "");
    }

    fn assert_apply_unchanged(
        reg: &SettingsRegistry,
        snapshot: &Arc<SettingsSnapshot>,
        text: &str,
        generation: u64,
        stamp: Option<WriteStamp>,
        rx: &watch::Receiver<SettingsChanged>,
    ) {
        assert_eq!(std::fs::read_to_string(reg.config_path()).unwrap(), text);
        assert!(Arc::ptr_eq(&reg.snapshot(), snapshot));
        assert_eq!(reg.generation(), generation);
        assert_eq!(reg.write_stamp(), stamp);
        assert!(!rx.has_changed().unwrap(), "failed apply must not notify");
        let inner = reg.inner.lock().unwrap();
        assert_eq!(inner.doc.to_string(), text, "staged edits must not leak");
        assert_eq!(inner.file, SettingsFile::parse_str(text).unwrap());
    }

    #[test]
    fn apply_rejects_toml_that_startup_cannot_load() {
        let seed = "# preserve me\n[git]\nautoCommit = true\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).unwrap();
        reg.pin("server.wsApi.port", json!(7000), "INTENTD_TCP_PORT")
            .unwrap();
        let snapshot = reg.snapshot();
        let rx = reg.subscribe();

        // The typed JSON schema accepts u64, but the current encoder turns
        // integers above i64::MAX into floats that startup cannot read as u64.
        let mut proposed: DocumentMut = seed.parse().unwrap();
        doc_set(&mut proposed, "prMonitor.debounceSeconds", &json!(u64::MAX)).unwrap();
        let parse_err = SettingsFile::parse_str(&proposed.to_string()).unwrap_err();
        assert!(parse_err.to_string().contains("prMonitor.debounceSeconds"));
        let err = reg
            .apply(&[
                ("git.autoCommit".into(), json!(false)),
                ("prMonitor.debounceSeconds".into(), json!(u64::MAX)),
            ])
            .expect_err("must reject values that cannot round-trip through TOML");
        assert!(matches!(err, Error::InvalidParams(_)), "{err}");
        assert!(
            err.to_string().contains("prMonitor.debounceSeconds"),
            "{err}"
        );
        assert_apply_unchanged(&reg, &snapshot, seed, 0, None, &rx);

        reg.apply(&set("rtk.enabled", json!(true))).unwrap();
        let fresh = SettingsRegistry::load(&path).expect("startup succeeds");
        assert_eq!(fresh.get("git.autoCommit"), Some(json!(true)));
        assert_eq!(fresh.get("prMonitor.debounceSeconds"), Some(json!(60)));
        assert_eq!(reg.origin("server.wsApi.port"), Some(SettingOrigin::Flag));
    }

    #[test]
    fn apply_write_failure_keeps_state_and_cannot_leak_into_later_writes() {
        let (dir, path) = temp_config(Some("# preserve me\n[git]\nautoCommit = true\n"));
        let reg = SettingsRegistry::load(&path).unwrap();
        reg.apply(&set("notifications.volume", json!(0.25)))
            .unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        let snapshot = reg.snapshot();
        let generation = reg.generation();
        let stamp = reg.write_stamp();
        let rx = reg.subscribe();

        // Force rename to fail even when tests run as root, while keeping
        // the last-good file available to restore byte-for-byte.
        let saved = dir.path().join("saved.toml");
        std::fs::rename(&path, &saved).unwrap();
        std::fs::create_dir(&path).unwrap();
        let err = reg
            .apply(&[
                ("git.autoCommit".into(), json!(false)),
                ("model.default".into(), json!("rejected-model")),
            ])
            .expect_err("cannot replace a directory with config.toml");
        assert!(matches!(err, Error::Internal(_)), "{err}");
        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(&saved, &path).unwrap();
        assert_apply_unchanged(&reg, &snapshot, &text, generation, stamp, &rx);
        assert!(reg.is_self_write(&text));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

        reg.apply(&set("rtk.enabled", json!(true))).unwrap();
        let fresh = SettingsRegistry::load(&path).unwrap();
        assert_eq!(fresh.get("git.autoCommit"), Some(json!(true)));
        assert_eq!(fresh.get("model.default"), Some(Value::Null));
        assert_eq!(fresh.origin("model.default"), Some(SettingOrigin::Default));
        assert_eq!(reg.generation(), generation + 1);
    }

    #[test]
    fn apply_rejects_unsupported_paths_and_enums_without_partial_changes() {
        for (invalid_path, value) in [
            ("future.setting", json!(true)),
            ("logging.level", json!("future-level")),
        ] {
            let seed = "# preserve me\n[git]\nautoCommit = true\n";
            let (_dir, path) = temp_config(Some(seed));
            let reg = SettingsRegistry::load(&path).unwrap();
            let snapshot = reg.snapshot();
            let rx = reg.subscribe();
            let err = reg
                .apply(&[
                    ("git.autoCommit".into(), json!(false)),
                    (invalid_path.into(), value),
                ])
                .unwrap_err();
            assert!(matches!(err, Error::InvalidParams(_)), "{err}");
            assert!(err.to_string().contains(invalid_path), "{err}");
            assert_apply_unchanged(&reg, &snapshot, seed, 0, None, &rx);
        }
    }

    #[test]
    fn quick_action_effort_blank_normalizes_on_write_and_reload() {
        let (_dir, path) = temp_config(None);
        let reg = SettingsRegistry::load(&path).unwrap();
        for (input, expected) in [
            ("", Value::Null),
            ("   ", Value::Null),
            (" High ", json!(" High ")),
        ] {
            reg.apply(&[("quickActions.defaultReasoningEffort".into(), json!(input))])
                .unwrap();
            assert_eq!(
                reg.get("quickActions.defaultReasoningEffort"),
                Some(expected.clone())
            );
            let fresh = SettingsRegistry::load(&path).unwrap();
            assert_eq!(
                fresh.get("quickActions.defaultReasoningEffort"),
                Some(expected)
            );
        }
    }

    #[test]
    fn quick_action_effort_round_trips_and_resets_independently() {
        let (_dir, path) = temp_config(Some("[quickActions]\ndefaultModel = \"existing\"\n"));
        let reg = SettingsRegistry::load(&path).unwrap();
        assert_eq!(
            reg.get("quickActions.defaultReasoningEffort"),
            Some(Value::Null)
        );
        assert_eq!(
            reg.get("quickActions.typeReasoningEffortOverrides"),
            Some(json!({}))
        );
        let snapshots = json!({"codex": {
            "defaultReasoningEffort": "high",
            "typeReasoningEffortOverrides": {"commit": "low"}
        }, "claude-code": {"defaultModel": "old"}});
        reg.apply(&[
            ("quickActions.defaultReasoningEffort".into(), json!("high")),
            (
                "quickActions.typeReasoningEffortOverrides".into(),
                json!({"commit": "low", "fast": ""}),
            ),
            ("quickActions.providerSettings".into(), snapshots.clone()),
        ])
        .unwrap();
        let fresh = SettingsRegistry::load(&path).unwrap();
        assert_eq!(
            fresh.get("quickActions.defaultReasoningEffort"),
            Some(json!("high"))
        );
        assert_eq!(
            fresh.get("quickActions.typeReasoningEffortOverrides"),
            Some(json!({"commit": "low", "fast": ""}))
        );
        assert_eq!(fresh.get("quickActions.providerSettings"), Some(snapshots));
        fresh
            .apply(&[
                ("quickActions.defaultReasoningEffort".into(), Value::Null),
                (
                    "quickActions.typeReasoningEffortOverrides".into(),
                    json!({}),
                ),
            ])
            .unwrap();
        let reset = SettingsRegistry::load(&path).unwrap();
        assert_eq!(
            reset.get("quickActions.defaultReasoningEffort"),
            Some(Value::Null)
        );
        assert_eq!(
            reset.get("quickActions.typeReasoningEffortOverrides"),
            Some(json!({}))
        );
        assert_eq!(
            reset.get("quickActions.defaultModel"),
            Some(json!("existing"))
        );
    }

    #[test]
    fn apply_preserves_open_provider_maps_and_pending_legacy_migration() {
        let seed = "# keep me\n[backgroundAgents]\ndefaultModel = \"old-model\"\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).unwrap();
        let legacy = reg.legacy_values();
        let providers = json!({
            "future.provider": {
                "futureOption": "new-choice",
                "nested": {"enabled": true, "values": [1, 0.5, "text"]},
                "empty": {}
            }
        });
        reg.apply(&[
            ("providers.enabled".into(), json!({"future.provider": true})),
            (
                "providers.paths".into(),
                json!({"future.provider": "/custom/bin"}),
            ),
            (
                "model.providerDefaults".into(),
                json!({"future.provider": "future-model"}),
            ),
            ("quickActions.providerSettings".into(), providers.clone()),
        ])
        .expect("open maps remain extensible while legacy import is pending");
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("# keep me"));
        let (parsed, pending) = SettingsFile::parse_str_with_legacy(&text).unwrap();
        assert_eq!(parsed, reg.snapshot().effective);
        assert_eq!(pending, legacy);
        assert_eq!(reg.legacy_values(), legacy);
        assert_eq!(reg.get("quickActions.providerSettings"), Some(providers));
        assert_eq!(reg.origin("providers.enabled"), Some(SettingOrigin::File));

        reg.apply(&set("providers.enabled", Value::Null)).unwrap();
        assert_eq!(reg.get("providers.enabled"), Some(Value::Null));
        assert_eq!(
            reg.origin("providers.enabled"),
            Some(SettingOrigin::Default)
        );
        reg.strip_legacy().unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            SettingsFile::parse_str(&text).unwrap(),
            reg.snapshot().effective
        );
    }

    #[test]
    fn validate_is_non_mutating_and_checks_rendered_config() {
        let seed = "# preserve me\n[git]\nautoCommit = true\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).unwrap();
        let snapshot = reg.snapshot();
        let rx = reg.subscribe();
        let unchanged = || {
            assert_eq!(std::fs::read_to_string(&path).unwrap(), seed);
            assert!(Arc::ptr_eq(&reg.snapshot(), &snapshot));
            assert_eq!(reg.generation(), 0);
            assert_eq!(reg.write_stamp(), None);
            assert!(!rx.has_changed().unwrap(), "preflight must not notify");
            let inner = reg.inner.lock().unwrap();
            assert_eq!(inner.doc.to_string(), seed);
            assert_eq!(inner.file, SettingsFile::parse_str(seed).unwrap());
        };

        reg.validate(&set("git.autoCommit", json!(false))).unwrap();
        unchanged();

        // JSON accepts this u64, but TOML encodes it as a float that startup
        // cannot load. Preflight must use the same document checks as apply.
        let error = reg
            .validate(&[
                ("git.autoCommit".into(), json!(false)),
                ("prMonitor.debounceSeconds".into(), json!(u64::MAX)),
            ])
            .expect_err("preflight must reject config that startup cannot load");
        assert!(matches!(error, Error::InvalidParams(_)), "{error}");
        assert!(error.to_string().contains("prMonitor.debounceSeconds"));
        unchanged();
    }

    #[test]
    fn apply_round_trips_through_a_fresh_registry() {
        let (_dir, path) = temp_config(None);
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.apply(&[
            ("git.autoCommit".to_string(), json!(false)),
            ("providers.active".to_string(), json!("claude-code")),
            (
                "model.providerDefaults".to_string(),
                json!({"claude-code": "claude-sonnet-4-5"}),
            ),
            ("mcp.disabledServers".to_string(), json!(["linear"])),
            ("notifications.volume".to_string(), json!(0.25)),
        ])
        .expect("apply");

        let reloaded = SettingsRegistry::load(&path).expect("reload from disk");
        assert_eq!(reloaded.get("git.autoCommit"), Some(json!(false)));
        assert_eq!(reloaded.get("providers.active"), Some(json!("claude-code")));
        assert_eq!(
            reloaded.get("model.providerDefaults"),
            Some(json!({"claude-code": "claude-sonnet-4-5"}))
        );
        assert_eq!(reloaded.get("mcp.disabledServers"), Some(json!(["linear"])));
        assert_eq!(reloaded.get("notifications.volume"), Some(json!(0.25)));
        assert_eq!(reloaded.origin("git.autoCommit"), Some(SettingOrigin::File));
    }

    #[test]
    fn legacy_compound_model_default_loads_as_the_split_triple() {
        // A user-authored config predating the bare-id contract carries a
        // compound `model.default`; the registry surfaces the split triple —
        // the effective state is identical to the split form and the on-disk
        // file is untouched.
        let legacy = "[model]\ndefault = \"codex:gpt-5\"\n";
        let (_dir, path) = temp_config(Some(legacy));
        let reg = SettingsRegistry::load(&path).expect("load legacy config");
        assert_eq!(reg.get("model.default"), Some(json!("gpt-5")));
        assert_eq!(reg.get("model.defaultProvider"), Some(json!("codex")));
        // The in-memory document is synced with the split, so both halves
        // report file origin and reset works on each independently.
        assert_eq!(reg.origin("model.default"), Some(SettingOrigin::File));
        assert_eq!(
            reg.origin("model.defaultProvider"),
            Some(SettingOrigin::File),
            "the split-off provider must report file origin, not default"
        );

        let (_dir2, path2) = temp_config(Some(
            "[model]\ndefault = \"gpt-5\"\ndefaultProvider = \"codex\"\n",
        ));
        let split = SettingsRegistry::load(&path2).expect("load split config");
        assert_eq!(
            reg.snapshot().effective,
            split.snapshot().effective,
            "legacy and split forms must produce identical effective settings"
        );
        assert_eq!(
            std::fs::read_to_string(&path).expect("read"),
            legacy,
            "normalization never rewrites the user's file"
        );

        // apply() on model.default persists the split-off provider: the
        // synced document already holds the split form, so rewriting the
        // default leaves `defaultProvider = "codex"` in the file and a
        // fresh load agrees with the running daemon — no silent provider
        // change across a restart.
        reg.apply(&set("model.default", json!("gpt-6")))
            .expect("update the default model");
        assert_eq!(reg.get("model.defaultProvider"), Some(json!("codex")));
        let reloaded = SettingsRegistry::load(&path).expect("reload after update");
        assert_eq!(reloaded.get("model.default"), Some(json!("gpt-6")));
        assert_eq!(
            reloaded.get("model.defaultProvider"),
            Some(json!("codex")),
            "the split-off provider must survive a write to model.default"
        );

        // settings.reset on the split-off provider durably clears it: the
        // apply(null) rewrite persists the normalized split form, so the
        // compound never resurrects the provider on the next load.
        reg.apply(&set("model.defaultProvider", Value::Null))
            .expect("reset the split-off provider");
        assert_eq!(reg.get("model.defaultProvider"), Some(Value::Null));
        let reloaded = SettingsRegistry::load(&path).expect("reload from disk");
        assert_eq!(
            reloaded.get("model.defaultProvider"),
            Some(Value::Null),
            "the cleared provider must not reappear on the next load"
        );
        assert_eq!(reloaded.get("model.default"), Some(json!("gpt-6")));

        // reload() (live-reload watcher path) normalizes the same way.
        reg.reload("[model]\ndefault = \"auggie:sonnet4.5\"\n")
            .expect("reload");
        assert_eq!(reg.get("model.default"), Some(json!("sonnet4.5")));
        assert_eq!(reg.get("model.defaultProvider"), Some(json!("auggie")));
        assert_eq!(
            reg.origin("model.defaultProvider"),
            Some(SettingOrigin::File)
        );
    }

    #[test]
    fn apply_preserves_comments_and_untouched_keys() {
        let seed = "# top comment\n\n[git]\n# keep me\nautoCommit = true\n\n[rtk]\n# rtk stays off\nenabled = false\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.apply(&set("git.autoCommit", json!(false)))
            .expect("apply");
        let text = std::fs::read_to_string(&path).expect("read");
        assert!(text.contains("# top comment"), "{text}");
        assert!(text.contains("# keep me"), "{text}");
        assert!(text.contains("autoCommit = false"), "{text}");
        // untouched section is byte-identical
        assert!(
            text.contains("[rtk]\n# rtk stays off\nenabled = false"),
            "{text}"
        );
    }

    #[test]
    fn apply_creates_missing_tables_without_disturbing_the_rest() {
        let seed = "# header\n[git]\nautoCommit = true\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.apply(&set("server.wsApi.enabled", json!(true)))
            .expect("apply");
        let text = std::fs::read_to_string(&path).expect("read");
        assert!(text.contains("# header"), "{text}");
        assert!(text.contains("autoCommit = true"), "{text}");
        assert!(text.contains("enabled = true"), "{text}");
        // the new value re-parses strictly and is effective
        let reloaded = SettingsRegistry::load(&path).expect("reload");
        assert_eq!(reloaded.get("server.wsApi.enabled"), Some(json!(true)));
    }

    #[test]
    fn apply_null_clears_an_optional_key_back_to_default() {
        let (_dir, path) = temp_config(Some("[providers]\nactive = \"codex\"\n"));
        let reg = SettingsRegistry::load(&path).expect("load");
        assert_eq!(reg.origin("providers.active"), Some(SettingOrigin::File));
        reg.apply(&set("providers.active", Value::Null))
            .expect("apply null");
        assert_eq!(reg.get("providers.active"), Some(Value::Null));
        assert_eq!(reg.origin("providers.active"), Some(SettingOrigin::Default));
        let text = std::fs::read_to_string(&path).expect("read");
        assert!(!text.contains("active"), "{text}");
    }

    #[test]
    fn apply_notifies_subscribers_with_the_changed_key_set() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        let mut rx = reg.subscribe();
        let notice = reg
            .apply(&[
                ("git.autoCommit".to_string(), json!(false)),
                ("rtk.enabled".to_string(), json!(true)),
            ])
            .expect("apply");
        assert_eq!(
            notice.changed,
            BTreeSet::from(["git.autoCommit".to_string(), "rtk.enabled".to_string()])
        );
        assert!(rx.has_changed().expect("sender alive"));
        assert_eq!(*rx.borrow_and_update(), notice);
    }

    #[test]
    fn unchanged_reload_preserves_original_snapshot_and_self_write_history() {
        let seed = "[git]\nautoCommit = true\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).unwrap();
        for self_written in [false, true] {
            if self_written {
                reg.apply(&set("git.autoCommit", json!(false))).unwrap();
            }
            let text = std::fs::read_to_string(&path).unwrap();
            let original = reg.snapshot();
            let generation = reg.generation();
            let stamp = reg.write_stamp();
            let notices = reg.subscribe();
            let notice = reg.reload(&text).unwrap();
            assert!(notice.changed.is_empty());
            assert_eq!(notice.generation, generation);
            assert!(reg.with_original_snapshot(&original, |current| current));
            assert_eq!(reg.write_stamp(), stamp);
            assert!(!notices.has_changed().unwrap());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        }
    }

    #[test]
    fn unchanged_reload_still_rejects_superseded_preparation() {
        let seed = "[server.wsApi]\nport = 6000\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).unwrap();
        let original = reg.snapshot();
        let prepared = reg.prepare_repository_reload(seed).unwrap();
        // Pins leave source_text unchanged but must invalidate the old candidate.
        reg.pin("server.wsApi.port", json!(7000), "INTENTD_TCP_PORT")
            .unwrap();
        let current = reg.snapshot();
        assert!(reg.publish_repository_reload(prepared, None).is_err());
        assert!(reg.prepare_repository_reload_at(seed, original).is_err());
        assert!(reg.with_original_snapshot(&current, |valid| valid));
        assert_eq!(reg.get("server.wsApi.port"), Some(json!(7000)));
        assert!(reg.reload(seed).unwrap().changed.is_empty());
        assert!(reg.with_original_snapshot(&current, |valid| valid));
        assert_eq!(reg.get("server.wsApi.port"), Some(json!(7000)));
    }

    #[test]
    fn changed_reload_and_restoration_never_revive_original_snapshot() {
        let seed = "[git]\nautoCommit = true\n";
        for edited in [
            "[git]\nautoCommit = false\n",
            "# edited\n[git]\nautoCommit = true\n",
        ] {
            let (_dir, path) = temp_config(Some(seed));
            let reg = SettingsRegistry::load(&path).unwrap();
            let original = reg.snapshot();
            let prepared = reg.prepare_repository_reload(seed).unwrap();
            reg.reload(edited).unwrap();
            assert!(!reg.with_original_snapshot(&original, |current| current));
            reg.reload(seed).unwrap();
            assert!(!reg.with_original_snapshot(&original, |current| current));
            // Restoring the exact bytes cannot authorize a pre-edit candidate.
            assert!(reg.publish_repository_reload(prepared, None).is_err());
            assert_eq!(reg.get("git.autoCommit"), Some(json!(true)));
        }
    }

    #[test]
    fn reload_applies_external_changes_and_ignores_pinned_keys() {
        let (_dir, path) = temp_config(Some("[server.wsApi]\nport = 6000\n"));
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.pin("server.wsApi.port", json!(7000), "INTENTD_TCP_PORT")
            .expect("pin");
        let rx = reg.subscribe();

        let notice = reg
            .reload("[server.wsApi]\nport = 9000\nenabled = true\n")
            .expect("reload");
        // the pinned port did not change effectively; enabled did
        assert_eq!(
            notice.changed,
            BTreeSet::from(["server.wsApi.enabled".to_string()])
        );
        assert_eq!(reg.get("server.wsApi.port"), Some(json!(7000)));
        assert_eq!(reg.get("server.wsApi.enabled"), Some(json!(true)));
        assert!(rx.has_changed().expect("sender alive"));
    }

    #[test]
    fn retired_flush_preferences_load_and_strip() {
        for raw in [r#""all""#, r#""systemOnly""#, r#""off""#, "true", "false"] {
            let seed = format!("[agents]\nflushQueuedMessages = {raw}\n");
            let (_dir, path) = temp_config(Some(&seed));
            let reg = SettingsRegistry::load(&path).expect("load legacy preference");
            assert_eq!(reg.get("agents.flushQueuedMessages"), None);
            assert_eq!(reg.origin("agents.flushQueuedMessages"), None);
            assert!(reg
                .apply(&set("agents.flushQueuedMessages", json!("off")))
                .is_err());
            reg.reload(&seed).expect("legacy preference reloads");
            assert_eq!(
                reg.strip_legacy().unwrap(),
                vec!["agents.flushQueuedMessages"]
            );
            assert!(!std::fs::read_to_string(&path)
                .unwrap()
                .contains("flushQueuedMessages"));
            assert!(SettingsRegistry::load(&path)
                .unwrap()
                .legacy_values()
                .is_empty());
        }
    }

    #[test]
    fn reload_rejects_invalid_text_and_keeps_last_good_state() {
        let (_dir, path) = temp_config(Some("[git]\nautoCommit = false\n"));
        let reg = SettingsRegistry::load(&path).expect("load");
        let err = reg.reload("[git]\nautoCommit = \"nope\"\n").unwrap_err();
        assert!(err.to_string().contains("git.autoCommit"), "{err}");
        let err = reg.reload("[bogus]\nkey = 1\n").unwrap_err();
        assert!(err.to_string().contains("bogus"), "{err}");
        assert_eq!(reg.get("git.autoCommit"), Some(json!(false)));
    }

    #[test]
    fn self_write_guard_tracks_generation_and_content_hash() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        assert_eq!(reg.generation(), 0);
        assert_eq!(reg.write_stamp(), None);
        assert!(!reg.is_self_write(""));

        reg.apply(&set("rtk.enabled", json!(true))).expect("apply");
        assert_eq!(reg.generation(), 1);
        let stamp = reg.write_stamp().expect("stamp after write");
        assert_eq!(stamp.generation, 1);
        let on_disk = std::fs::read_to_string(&path).expect("read");
        assert!(reg.is_self_write(&on_disk));
        assert!(!reg.is_self_write(&format!("{on_disk}\n# external edit\n")));

        reg.apply(&set("rtk.enabled", json!(false)))
            .expect("apply again");
        assert_eq!(reg.generation(), 2);
        assert_ne!(reg.write_stamp(), Some(stamp));
    }

    #[test]
    fn recent_self_writes_all_match_the_guard() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.apply(&set("rtk.enabled", json!(true)))
            .expect("apply A");
        let write_a = std::fs::read_to_string(&path).expect("read A");
        reg.apply(&set("rtk.enabled", json!(false)))
            .expect("apply B");
        let write_b = std::fs::read_to_string(&path).expect("read B");
        // A stale/coalesced watcher read can observe the file at any *recent*
        // self-write, not just the last one — both must be classified as
        // self-writes so the watcher never adopts them as external edits.
        assert!(reg.is_self_write(&write_b), "latest write must match");
        assert!(
            reg.is_self_write(&write_a),
            "earlier recent write must match"
        );
    }

    #[test]
    fn self_write_history_is_bounded() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.apply(&set("agents.maxConcurrent", json!(1)))
            .expect("apply first");
        let first = std::fs::read_to_string(&path).expect("read first");
        for i in 2..=(i64::try_from(SELF_WRITE_HISTORY).expect("small const") + 1) {
            reg.apply(&set("agents.maxConcurrent", json!(i)))
                .expect("apply");
        }
        // The first write has been evicted from the bounded history; the
        // most recent writes still match.
        assert!(!reg.is_self_write(&first));
        let latest = std::fs::read_to_string(&path).expect("read latest");
        assert!(reg.is_self_write(&latest));
    }

    #[test]
    fn reload_clears_the_self_write_history() {
        let (_dir, path) = temp_config(Some(""));
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.apply(&set("rtk.enabled", json!(true))).expect("apply");
        let self_written = std::fs::read_to_string(&path).expect("read");
        assert!(reg.is_self_write(&self_written));
        // Adopting an external edit supersedes every earlier self-write: a
        // later manual revert to those bytes must be treated as external.
        reg.reload("[git]\nautoCommit = false\n").expect("reload");
        assert!(!reg.is_self_write(&self_written));
        assert_eq!(reg.write_stamp(), None);
    }

    #[test]
    fn atomic_write_leaves_no_temp_files_and_valid_content() {
        let (dir, path) = temp_config(None);
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.apply(&set("git.autoCommit", json!(false)))
            .expect("apply");
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(std::result::Result::ok)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name != "config.toml")
            .collect();
        assert!(
            leftovers.is_empty(),
            "temp files left behind: {leftovers:?}"
        );
        // the on-disk file is complete and strictly parseable
        let text = std::fs::read_to_string(&path).expect("read");
        SettingsFile::parse_str(&text).expect("valid config on disk");
    }

    #[test]
    fn concurrent_reads_see_consistent_snapshots() {
        let (_dir, path) = temp_config(Some(""));
        let reg = Arc::new(SettingsRegistry::load(&path).expect("load"));
        let snap_before = reg.snapshot();
        reg.apply(&set("rtk.enabled", json!(true))).expect("apply");
        // the old snapshot is immutable; new reads see the new value
        assert!(!snap_before.effective.rtk.enabled);
        assert!(reg.snapshot().effective.rtk.enabled);
    }

    #[test]
    fn load_tolerates_legacy_workspace_overrides_and_captures_them() {
        let seed = "[model]\ndefault = \"m0\"\nworkspaceOverrides = { ws1 = \"m1\" }\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).expect("legacy key must not refuse load");
        // The legacy key is not a registry path: unknown on the wire surface.
        assert_eq!(reg.get("model.workspaceOverrides"), None);
        assert_eq!(reg.origin("model.workspaceOverrides"), None);
        // The rest of the file is effective as usual.
        assert_eq!(reg.get("model.default"), Some(json!("m0")));
        // The captured value is available for the boot import.
        assert_eq!(
            reg.legacy_values().get("model.workspaceOverrides"),
            Some(&json!({ "ws1": "m1" }))
        );
    }

    #[test]
    fn strip_legacy_rewrites_file_preserving_comments() {
        let seed = "# top comment\n\n[model]\n# my default\ndefault = \"m0\"\nworkspaceOverrides = { ws1 = \"m1\" }\n\n[git]\n# keep me\nautoCommit = false\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).expect("load");
        let stripped = reg.strip_legacy().expect("strip");
        assert_eq!(stripped, vec!["model.workspaceOverrides".to_string()]);

        let text = std::fs::read_to_string(&path).expect("read");
        assert!(!text.contains("workspaceOverrides"), "{text}");
        assert!(text.contains("# top comment"), "{text}");
        assert!(text.contains("# my default"), "{text}");
        assert!(text.contains("default = \"m0\""), "{text}");
        assert!(text.contains("# keep me"), "{text}");
        assert!(text.contains("autoCommit = false"), "{text}");

        // The strip counts as a self-write for the live-reload watcher, and
        // the captured map is cleared (second strip is a no-op).
        assert!(reg.is_self_write(&text));
        assert!(reg.legacy_values().is_empty());
        assert_eq!(
            reg.strip_legacy().expect("no-op strip"),
            Vec::<String>::new()
        );

        // A fresh registry loads the stripped file cleanly with no legacy.
        let reloaded = SettingsRegistry::load(&path).expect("clean reload");
        assert!(reloaded.legacy_values().is_empty());
        assert_eq!(reloaded.get("model.default"), Some(json!("m0")));
    }

    #[test]
    fn strip_legacy_is_a_no_op_without_legacy_keys() {
        let seed = "[git]\nautoCommit = false\n";
        let (_dir, path) = temp_config(Some(seed));
        let reg = SettingsRegistry::load(&path).expect("load");
        assert_eq!(reg.strip_legacy().expect("no-op"), Vec::<String>::new());
        // The file was not rewritten at all.
        assert_eq!(std::fs::read_to_string(&path).expect("read"), seed);
        assert_eq!(reg.generation(), 0);
    }

    #[test]
    fn rollback_restores_daemon_mode_after_failed_mixed_batch() {
        let (_dir, path) = temp_config(Some("[daemon]\nmode = \"node\"\n"));
        let reg = SettingsRegistry::load(&path).expect("load");
        reg.apply(&set("daemon.mode", json!("regular")))
            .expect("node -> regular allowed");
        assert_eq!(
            reg.snapshot().effective.daemon.mode,
            intent_core::settings_file::DaemonMode::Regular
        );
        // Normal apply still rejects regular -> node.
        let err = reg
            .apply(&set("daemon.mode", json!("node")))
            .expect_err("regular -> node must still reject on forward apply");
        assert!(matches!(err, Error::InvalidParams(_)), "{err}");
        // Rollback bypasses the forward-only guard to restore prior mode.
        reg.rollback_with_repository_write(&set("daemon.mode", json!("node")), None, None)
            .expect("rollback must restore prior daemon.mode");
        assert_eq!(
            reg.snapshot().effective.daemon.mode,
            intent_core::settings_file::DaemonMode::Node
        );
    }

    #[test]
    fn load_still_rejects_other_unknown_keys() {
        let seed = "[model]\nworkspaceOverrides = {}\n\n[agents]\nbogusKey = 1\n";
        let (_dir, path) = temp_config(Some(seed));
        let Err(err) = SettingsRegistry::load(&path) else {
            panic!("unknown key must refuse load")
        };
        assert!(err.to_string().contains("bogusKey"), "{err}");
    }
}
