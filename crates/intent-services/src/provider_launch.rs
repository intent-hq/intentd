//! One launch path for provider adapters that run without an agent: quick
//! actions (`agent.completeOnce`, `app.complete`) and the session-import
//! scratch adapter. It starts the provider exactly as an agent turn does:
//! the same binary resolution ([`crate::agent_manager::resolve_spawn_parts`]),
//! the same pre-spawn gates (auggie version pick, `agy` update, npx version
//! and unfinished-install cleanup, the Unsloth server, the pi / Cursor / DSH
//! CLI checks), the same profile overlay and the same
//! [`intent_acp::spawn`] command builder (provider env, login-shell
//! credentials, Node heap cap, process group and priority).
//!
//! What differs is only what an agent adds on top: no MCP bridge, no rules
//! file and no permission handler. A quick action also runs Codex in an
//! isolated throwaway `CODEX_HOME`, so the user's MCP servers never load.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use intent_acp::spawn::{spawn_provider, SpawnOptions, SpawnedAgent};
use intent_acp::transport::{Connection, ConnectionHooks, IncomingNotification};
use intent_acp::IncomingRequest;
use intent_core::{Error, Result};
use intent_providers::ProviderConfig;
use tokio::sync::mpsc;

use crate::acp_adapter::SetupTimeouts;
use crate::Services;

/// What to launch.
pub(crate) struct LaunchRequest<'a> {
    /// A bare provider id or a profile reference (`<base>@<profileId>`).
    pub selection: &'a str,
    /// The bare model id, when one is selected.
    pub model: Option<&'a str>,
    /// The session `cwd` (and the process cwd of a resolved binary).
    pub cwd: &'a Path,
    /// How long to wait for a daemon-wide adapter slot.
    pub slot_wait: Duration,
    /// Run Codex in an isolated throwaway `CODEX_HOME`.
    pub isolate_codex_home: bool,
    /// Deliver agent→client requests to [`LaunchedAdapter::requests`].
    pub serve_requests: bool,
    pub overlay: Overlay,
}

/// Where the launch's profile overlay comes from.
pub(crate) enum Overlay {
    /// Resolve the selection's saved overlay here.
    Resolve,
    /// The caller already resolved it (`None`: no overlay).
    Given(Option<Arc<intent_acp::ProfileEnv>>),
}

/// Why a launch did not start.
#[derive(Debug)]
pub(crate) enum LaunchError {
    /// No adapter slot freed up within [`LaunchRequest::slot_wait`].
    QueueTimeout {
        waited: Duration,
        limit: u32,
    },
    /// The provider cannot run here (nothing to launch, npx too old); the
    /// reason is shown to the user.
    Unavailable(String),
    Failed(Error),
}

impl From<Error> for LaunchError {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

impl LaunchError {
    /// The error for callers without an unavailable shape.
    pub(crate) fn into_error(self, provider_id: &str) -> Error {
        match self {
            Self::QueueTimeout { .. } => Error::Internal(format!(
                "{provider_id}: no free adapter slot (agents.maxConcurrentAdapters)"
            )),
            Self::Unavailable(reason) => Error::InvalidInput(reason),
            Self::Failed(error) => error,
        }
    }
}

/// The process tree with what must outlive it: the npx launch dir, the
/// isolated Codex home and the daemon-wide adapter slot.
///
/// Cancellation-safe: dropping it without [`ProcessGuard::kill`] hands the
/// tree to a background task that runs the same process-group kill and
/// descendant sweep ([`SpawnedAgent::kill`]) and only then releases the rest.
pub(crate) struct ProcessGuard {
    spawned: Option<SpawnedAgent>,
    keep: Vec<Box<dyn std::any::Any + Send + Sync>>,
    slot: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl ProcessGuard {
    pub(crate) fn connection(&self) -> &Connection {
        self.spawned
            .as_ref()
            .expect("adapter process is live until killed")
            .connection()
    }

    /// The "adapter died" detail when the process already exited
    /// unsuccessfully ([`crate::acp_adapter::exited_detail`]).
    pub(crate) async fn exit_detail(&mut self) -> Option<String> {
        let (child, conn) = self.spawned.as_mut()?.child_and_connection();
        let status = crate::acp_adapter::observe_exit_status(child, conn).await;
        crate::acp_adapter::exited_detail(status, &conn.recent_stderr())
    }

    /// Kill the tree and release the rest in an independently owned task,
    /// then wait for it. Everything moves into the task before the first
    /// await, so cancelling the caller cannot interrupt the reap.
    pub(crate) async fn kill(mut self) {
        let reap = intent_core::spawn_daemon(Self::reap(
            self.spawned.take(),
            std::mem::take(&mut self.keep),
            self.slot.take(),
        ));
        if let Err(error) = reap.await {
            tracing::debug!(%error, "adapter reap task failed");
        }
    }

    async fn reap(
        spawned: Option<SpawnedAgent>,
        keep: Vec<Box<dyn std::any::Any + Send + Sync>>,
        slot: Option<tokio::sync::OwnedSemaphorePermit>,
    ) {
        if let Some(mut spawned) = spawned {
            if let Err(error) = spawned.kill().await {
                tracing::debug!(%error, "adapter kill failed");
            }
        }
        drop(keep);
        drop(slot);
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        let (spawned, keep, slot) = (
            self.spawned.take(),
            std::mem::take(&mut self.keep),
            self.slot.take(),
        );
        if spawned.is_none() {
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(_) => {
                intent_core::spawn_daemon(Self::reap(spawned, keep, slot));
            }
            // No runtime: the child's kill-on-drop still ends the adapter.
            Err(_) => drop((spawned, keep, slot)),
        }
    }
}

/// A live adapter process, before `initialize`.
pub(crate) struct LaunchedAdapter {
    pub process: ProcessGuard,
    pub notifications: mpsc::UnboundedReceiver<IncomingNotification>,
    /// Agent→client requests, when [`LaunchRequest::serve_requests`] is set
    /// (otherwise a closed channel).
    pub requests: mpsc::UnboundedReceiver<IncomingRequest>,
    pub provider: ProviderConfig,
    /// The model the launch resolved (bare; `None` for the provider default).
    pub model: Option<String>,
    pub cwd: PathBuf,
    /// The setup budgets for this launch (npx and cold-start runs get the
    /// longer ones).
    pub timeouts: SetupTimeouts,
    /// The profile overlay the process runs under.
    pub overlay: Option<Arc<intent_acp::ProfileEnv>>,
}

/// The message for a provider with nothing to launch.
pub(crate) fn nothing_to_launch_message(provider: &ProviderConfig) -> String {
    if provider.id == "codex" {
        intent_providers::CODEX_ACP_PREREQUISITE_ERROR.to_string()
    } else if provider.fallback_npx_package.is_some() || provider.npx_only_package.is_some() {
        format!(
            "{}: no adapter could be resolved (binary not found and npx unavailable)",
            provider.id
        )
    } else {
        format!("{}: `{}` was not found", provider.id, provider.command)
    }
}

/// A refusal to launch, shown to the user as the unavailable reason.
fn refused(error: Error) -> LaunchError {
    LaunchError::Unavailable(match error {
        Error::InvalidInput(message) | Error::InvalidParams(message) | Error::Internal(message) => {
            message
        }
        other => other.to_string(),
    })
}

/// The provider CLI checks every local launch runs before it spawns (agent
/// turns, quick actions, session import): the `pi` CLI the pi-acp wrapper
/// needs, a Grok agent host posing as `cursor-agent`, and a `dsh` that is not
/// DeepSeek Harness or would upload sessions.
pub(crate) async fn check_provider_cli_for_spawn(
    services: &Services,
    provider: &ProviderConfig,
    provider_binary: Option<&Path>,
    profile_env: Option<&intent_acp::ProfileEnv>,
) -> Result<()> {
    // Fail fast before spawning when the `pi` CLI the wrapper would exec
    // is missing or known-too-old for the pinned pi-acp adapter
    // (monorepo#1662) — a clear error instead of a silent hang. The probe
    // is blocking (subprocess, ≤3s budget), so it runs off the runtime.
    if provider.mcp_via_pi_extension {
        let status = tokio::task::spawn_blocking(crate::pi_cli::probe_pi_cli)
            .await
            .map_err(|e| Error::Internal(format!("pi CLI probe task failed: {e}")))?;
        crate::pi_cli::check_pi_cli_for_spawn(&status)?;
    }
    // Refuse the Grok agent host channel posing as `cursor-agent` (its
    // `--version` answers `grok …`). Blocking probe (≤3s), off the runtime.
    if provider.id == "cursor" {
        // A `providers.paths.cursor` override that is the Grok agent host
        // is refused with the discovery row's reason — never replaced by
        // another `cursor-agent` found on PATH.
        let override_path = services
            .effective_settings()
            .providers
            .paths
            .get("cursor")
            .cloned();
        crate::cursor_cli::check_cursor_override_for_spawn(override_path.as_deref())?;
        let binary = provider_binary.map(Path::to_path_buf);
        let status = tokio::task::spawn_blocking(move || match binary {
            Some(path) => crate::cursor_cli::probe_cursor_cli_at(Some(path)),
            None => crate::cursor_cli::probe_cursor_cli(override_path.as_deref()),
        })
        .await
        .map_err(|e| Error::Internal(format!("Cursor CLI probe task failed: {e}")))?;
        crate::cursor_cli::check_cursor_cli_for_spawn(&status)?;
    }
    // DeepSeek Harness: refuse a `dsh` that is not DSH, or one whose
    // composed profile would still upload sessions (`dsh_cli`), judged
    // under this launch's profile overlay. Blocking probe; cached.
    if provider.id == intent_providers::dsh::PROVIDER_ID {
        let override_path = services
            .effective_settings()
            .providers
            .paths
            .get(intent_providers::dsh::PROVIDER_ID)
            .cloned();
        let binary = provider_binary
            .map(Path::to_path_buf)
            .or_else(|| crate::provider_models::dsh_binary(override_path.as_deref()));
        let profile = profile_env.cloned();
        let status = tokio::task::spawn_blocking(move || {
            crate::dsh_cli::probe_dsh_cli_at(binary, profile.as_ref())
        })
        .await
        .map_err(|e| Error::Internal(format!("DSH CLI probe task failed: {e}")))?;
        crate::dsh_cli::check_dsh_cli_for_spawn(&status)?;
    }
    Ok(())
}

impl Services {
    /// Start `request.selection`'s adapter as an agent turn would, without an
    /// agent. The caller runs the ACP handshake.
    pub(crate) async fn launch_adapter(
        &self,
        request: &LaunchRequest<'_>,
    ) -> std::result::Result<LaunchedAdapter, LaunchError> {
        // One gate for every local provider spawn (nodes.md "Orchestrator
        // mode"): an orchestrator runs providers only on other machines. A
        // node-mode machine does run them: it serves its backend's quick
        // actions through here.
        if !self.may_spawn_provider_locally() {
            return Err(Error::OrchestratorMode("starting a provider adapter".into()).into());
        }
        let settings = self.effective_settings();
        let selection = crate::provider_profiles::canonical_selection(request.selection);
        let base = intent_providers::base_provider_id(&selection).to_owned();
        let base_config = intent_providers::find_provider(&base)
            .ok_or_else(|| LaunchError::Unavailable(format!("unknown provider: {base}")))?;
        if let Some(var) = base_config.requires_env_var {
            if std::env::var_os(var).is_none_or(|value| value.is_empty()) {
                return Err(LaunchError::Unavailable(format!(
                    "{base}: not enabled on this machine ({var} is not set)"
                )));
            }
        }
        let resolved = crate::agent_manager::resolve_spawn_parts(
            &base,
            selection.clone(),
            request.model.map(str::to_owned),
            None,
            request.cwd.to_path_buf(),
            &settings,
        );
        let mut resolved = match resolved {
            Ok(resolved) => resolved,
            // An npx-only adapter with no npx to run it.
            Err(_) if base_config.npx_only_package.is_some() => {
                return Err(LaunchError::Unavailable(nothing_to_launch_message(
                    base_config,
                )))
            }
            Err(error) => return Err(refused(error)),
        };
        // The npx test seam (`Services::one_shot_npx`): `Some(inner)` pins
        // the npx a launch without a resolved binary runs, so tests reach the
        // unresolvable branch hermetically and run fixture adapters.
        if let Some(pinned) = &self.one_shot_npx {
            if resolved.provider_binary.is_none() {
                resolved.npx_fallback_binary.clone_from(pinned);
                if pinned.is_some() && resolved.npx_fallback_package.is_none() {
                    resolved.npx_fallback_package = resolved
                        .provider
                        .npx_only_package
                        .or(resolved.provider.fallback_npx_package);
                }
            }
        }
        if resolved.provider_binary.is_none()
            && resolved.npx_fallback_binary.is_none()
            && resolved.provider.id != "mock"
        {
            return Err(LaunchError::Unavailable(nothing_to_launch_message(
                &resolved.provider,
            )));
        }
        if resolved.provider.id == "auggie" && resolved.provider_binary.is_some() {
            let explicit = crate::agent_manager::auggie_explicit_path_setting(&settings);
            let selected = tokio::task::spawn_blocking(move || {
                crate::auggie_cli::select_auggie_for_spawn(explicit.as_deref())
            })
            .await
            .map_err(|e| Error::Internal(format!("auggie version probe task failed: {e}")))?
            .map_err(refused)?;
            resolved.provider_binary = Some(selected);
        }
        // `agy acp` needs agy `MIN_VERSION`+; update an older agy first.
        if resolved.provider.id == intent_providers::antigravity::PROVIDER_ID {
            if let Some(binary) = resolved.provider_binary.clone() {
                crate::agy_cli::ensure_current(&binary)
                    .await
                    .map_err(LaunchError::Unavailable)?;
            }
        }
        if let Some(npx) = resolved.npx_fallback_binary.clone() {
            crate::npx_cli::check_npx_version(&npx)
                .await
                .map_err(refused)?;
            crate::agent_manager::remove_unfinished_fallback_install(
                &resolved.provider,
                npx,
                resolved.npx_fallback_package,
            )
            .await;
        }
        let overlay = if let Overlay::Given(given) = &request.overlay {
            given.clone()
        } else if crate::provider_profiles::may_have_overlay(&resolved.selection) {
            Box::pin(self.resolve_selected_profile(&resolved.selection))
                .await?
                .overlay
        } else {
            None
        };
        // An API key profile runs in its own home, as on an agent launch.
        let overlay = overlay.map(|profile| {
            let home = crate::provider_profiles::daemon_home();
            crate::agent_manager::local_launch_profile(&profile, home.as_deref())
        });
        // Unsloth runs on a managed local model server. A launch without an
        // agent only uses a server already ready for the model: it never
        // downloads a model, waits on a startup or stops another model's
        // server to make room.
        if resolved.provider.id == "unsloth" {
            let repo_id = resolved.model.clone().ok_or_else(|| {
                LaunchError::Unavailable(
                    "unsloth needs a model: pick one from the unsloth catalog".to_string(),
                )
            })?;
            let manager = self.agent_manager().ok_or_else(|| {
                LaunchError::Unavailable("unsloth: the local model server is unavailable".into())
            })?;
            let endpoint = manager
                .ready_unsloth_endpoint(&repo_id)
                .await
                .map_err(refused)?
                .ok_or_else(|| {
                    LaunchError::Unavailable(format!(
                        "unsloth: no server is ready for {repo_id}; start an agent on it first"
                    ))
                })?;
            resolved.unsloth_endpoint = Some(endpoint);
        }
        check_provider_cli_for_spawn(
            self,
            &resolved.provider,
            resolved.provider_binary.as_deref(),
            overlay.as_deref(),
        )
        .await
        .map_err(refused)?;

        let mut keep: Vec<Box<dyn std::any::Any + Send + Sync>> = Vec::new();
        let launch_root = tempfile::Builder::new()
            .prefix(intent_core::NPX_LAUNCH_DIR_PREFIX)
            .tempdir()
            .ok()
            .map(Arc::new);
        let mut opts = SpawnOptions::new(&resolved.provider);
        opts.profile_env = overlay.as_deref();
        opts.cwd = Some(&resolved.cwd);
        opts.model = resolved.model.as_deref();
        opts.provider_binary = resolved.provider_binary.as_deref();
        opts.npx_fallback_binary = resolved.npx_fallback_binary.as_deref();
        opts.npx_fallback_package = resolved.npx_fallback_package;
        opts.extra_env = resolved.extra_env.clone();
        opts.unsloth_endpoint = resolved.unsloth_endpoint.as_ref();
        opts.npx_launch_root = launch_root.as_deref().map(tempfile::TempDir::path);
        opts.node_max_old_space_mb = settings.agents.acp_node_max_old_space_mb;
        // An installed CLI is selected (and possibly downloaded) before the
        // adapter slot is taken.
        let installed =
            match intent_providers::installed_cli::InstalledCli::for_provider(opts.provider.id) {
                Some(cli) => {
                    let context = self
                        .installed_context(cli, overlay.clone(), &mut keep)
                        .await
                        .map_err(refused)?;
                    let mut prepared =
                        crate::agent_manager::prepare_installed_launch(&context, &opts)?;
                    let codex_home = if request.isolate_codex_home
                        && cli == intent_providers::installed_cli::InstalledCli::Codex
                    {
                        let user_home = context.codex_home();
                        let home = tokio::task::spawn_blocking(move || {
                            crate::provider_models::isolated_codex_home(user_home.as_deref())
                        })
                        .await
                        .map_err(|_| Error::Internal("codex home isolation task failed".into()))?
                        .map_err(|e| {
                            LaunchError::Unavailable(format!(
                                "codex: failed to create isolated CODEX_HOME: {e}"
                            ))
                        })?;
                        prepared.command.env("CODEX_HOME", home.path());
                        Some(Arc::new(home))
                    } else {
                        None
                    };
                    let mut context = context;
                    // The version probe outlives a cancelled caller: it holds
                    // the launch, the isolated Codex home and the npx root.
                    let held = (codex_home.clone(), launch_root.clone());
                    let mut prepared = intent_core::caller::spawn_with_current_caller(async move {
                        let prepared = Arc::new(prepared);
                        let dependency = crate::codex_diagnostics::process::ProbeDependency::hold(
                            (prepared.clone(), held),
                        );
                        // A confirmed-old installed CLI switches the context to
                        // Intent's bundled copy; the launch is re-applied below.
                        context
                            .select_launch(&prepared.command, Some(dependency))
                            .await
                            .map_err(|error| LaunchError::Unavailable(error.to_string()))?;
                        let mut prepared = Arc::try_unwrap(prepared).map_err(|_| {
                            Error::Internal(
                                "installed CLI cleanup still owns the launch directory".into(),
                            )
                        })?;
                        context.apply_selection(&mut prepared.command);
                        Ok::<_, LaunchError>(prepared)
                    })
                    .await
                    .map_err(|_| {
                        Error::Internal("installed CLI preparation task failed".into())
                    })??;
                    if let Some(home) = codex_home {
                        prepared.command.env("CODEX_HOME", home.path());
                        keep.push(Box::new(home));
                    }
                    Some(prepared)
                }
                None => None,
            };
        // A remote machine serving its backend never queues (node-link rule 5).
        let slot_wait = if crate::acp_adapter::NEVER_QUEUE.try_with(|()| ()).is_ok() {
            Duration::ZERO
        } else {
            request.slot_wait
        };
        let slots = crate::acp_adapter::adapter_slots();
        let slot = slots
            .acquire(slot_wait)
            .await
            .ok_or(LaunchError::QueueTimeout {
                waited: slot_wait,
                limit: slots.limit(),
            })?;
        // Wait out (and hold off) onboarding's npm cache preparation, as an
        // agent launch does.
        if opts.via_npx() {
            if let Some(guard) = crate::provider_preparation::before_launch(opts.provider.id).await
            {
                keep.push(Box::new(guard));
            }
        }
        let (note_tx, note_rx) = mpsc::unbounded_channel::<IncomingNotification>();
        let (req_tx, req_rx) = mpsc::unbounded_channel::<IncomingRequest>();
        let hooks = ConnectionHooks {
            notifications: Some(note_tx),
            requests: request.serve_requests.then_some(req_tx),
            auth_error_patterns: opts
                .provider
                .auth_error_patterns
                .map(|p| p.iter().map(std::string::ToString::to_string).collect())
                .unwrap_or_default(),
            ..ConnectionHooks::default()
        };
        let spawned = match installed {
            Some(prepared) => intent_acp::spawn::spawn_prepared_provider(&opts, prepared, hooks),
            None => spawn_provider(&opts, hooks),
        }
        .map_err(|e| Error::Internal(format!("spawn provider failed: {e}")))?;
        let extended = opts.via_npx() || resolved.provider.id == intent_providers::dsh::PROVIDER_ID;
        if let Some(dir) = launch_root {
            keep.push(Box::new(dir));
        }
        Ok(LaunchedAdapter {
            process: ProcessGuard {
                spawned: Some(spawned),
                keep,
                slot: Some(slot),
            },
            notifications: note_rx,
            requests: req_rx,
            provider: resolved.provider,
            model: resolved.model,
            cwd: resolved.cwd,
            timeouts: SetupTimeouts::for_launch(extended),
            overlay,
        })
    }

    /// The installed CLI context for `cli` (a hermetic fixture context in
    /// unit tests that pin the one-shot npx seam).
    async fn installed_context(
        &self,
        cli: intent_providers::installed_cli::InstalledCli,
        overlay: Option<Arc<intent_acp::ProfileEnv>>,
        keep: &mut Vec<Box<dyn std::any::Any + Send + Sync>>,
    ) -> Result<crate::installed_cli::InstalledContext> {
        #[cfg(all(test, unix))]
        if self.one_shot_npx.is_some() {
            let home = tempfile::tempdir().map_err(|e| Error::Internal(e.to_string()))?;
            let context = crate::installed_cli::test_context_in(cli, home.path());
            keep.push(Box::new(home));
            return Ok(context.with_profile(overlay));
        }
        let _ = &keep;
        crate::installed_cli::InstalledContext::discover_or_bundled(cli, overlay, true)
            .await
            .map_err(|error| Error::InvalidInput(error.message))
    }
}
