//! Shared plumbing for ephemeral ACP adapter runs: how to launch the adapter,
//! the npx-aware per-stage timeout budgets, the `initialize` params, and the
//! teardown/exit-attribution helpers.
//!
//! Two callers share this module: the model probe
//! ([`crate::provider_models`], "spawn → initialize → session/new → collect
//! models → kill") and the one-shot completion runner
//! ([`crate::one_shot_acp`], which adds a `session/prompt` phase). Everything
//! here is stage-agnostic — the stage sequencing itself lives with each
//! caller.
//!
//! It also owns the daemon-wide **adapter concurrency bound**
//! ([`AdapterSlots`], monorepo#2062). An ephemeral adapter is not a cheap
//! child: a measured one-shot chain (npx → adapter → provider CLI) costs
//! ~610 MB and lives up to the caller's timeout, and one-shots never enter
//! `ProcessRegistry`, so they consume no `agents.maxConcurrent` slot. Before
//! this bound the only ceiling was `server.maxOutstandingRpcs` (256), i.e.
//! ~156 GB of adapters. The bound lives here, at [`spawn_adapter`], rather
//! than at each call site because this is the single place an ephemeral
//! adapter is born: every present and future caller is covered, and the
//! permit's lifetime binds to the returned [`SpawnedAdapter`], so it is
//! released exactly when the child is reaped or dropped — including on the
//! panic and early-return paths a call-site guard would have to re-derive.

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use intent_acp::spawn::{npm_workspace_selector_env_keys, LAUNCHD_XPC_FLAGS_ENV};
#[cfg(unix)]
use intent_acp::{descendant_pids, sweep_escaped_descendants};
use intent_acp::{
    Connection, ConnectionHooks, IncomingNotification, IncomingRequest, NpxLaunchDir,
};
use intent_core::config::DEFAULT_MAX_CONCURRENT_ADAPTERS;
use intent_providers::enhanced_path;
use serde_json::{json, Value};
use tokio::io::AsyncRead;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

/// Hard cap on the setup phase (`initialize` + `session/new`) for resolved
/// binaries (mirrors the FE's 15s outer timeout). Deliberately smaller than
/// the sum of the per-stage budgets (4s + 10s + 2s grace), matching the FE:
/// the outer cap is the real bound and preempts slow-but-not-stuck stages.
const OVERALL_TIMEOUT: Duration = Duration::from_secs(15);
/// Per-request timeout for `initialize` for resolved binaries (FE: 4s).
const INITIALIZE_TIMEOUT: Duration = Duration::from_secs(4);
/// `initialize` budget for npx-run adapters: shared with remote node npx launches.
const NPX_INITIALIZE_TIMEOUT: Duration = intent_acp::NPX_INITIALIZE_TIMEOUT;
/// Overall setup cap for npx-run adapters, kept bounded but sized to cover
/// the full per-stage sum (45s initialize + 20s session/new + 2s grace) so a
/// cold install that eats the initialize budget cannot starve `session/new`
/// of its own window. This is also the worst-case latency of a `forceRefresh`
/// `models.list` against a hung npx adapter — an accepted trade-off for
/// surviving cold installs.
const NPX_OVERALL_TIMEOUT: Duration = Duration::from_secs(70);
/// Per-request timeout for `session/new` for resolved binaries (FE: 8–10s).
const SESSION_NEW_TIMEOUT: Duration = Duration::from_secs(10);
/// `session/new` budget for npx-run adapters: claude-agent-acp boots the
/// underlying CLI while creating the session, which alone takes ~10s even
/// with a warm npx cache — a flat 10s budget times out right at the wire.
const NPX_SESSION_NEW_TIMEOUT: Duration = Duration::from_secs(20);
/// Slack the overall setup cap leaves past the per-stage sum when a test
/// widens the stage budgets (`AcpAdapterCommand::setup_budget`).
const SETUP_BUDGET_GRACE: Duration = Duration::from_secs(2);

/// The daemon-wide ephemeral-adapter concurrency bound: a counting semaphore
/// plus the limit it was built with (kept for the queue-timeout diagnostic,
/// since a semaphore cannot report its own capacity).
///
/// Fair by construction — `tokio::sync::Semaphore` hands permits out in FIFO
/// order — so a queued caller cannot be starved by later arrivals and the
/// wait a caller observes is bounded by the runs ahead of it.
pub(crate) struct AdapterSlots {
    permits: Arc<Semaphore>,
    limit: u32,
}

impl AdapterSlots {
    /// A bound admitting `limit` concurrent adapters. `limit` is clamped to at
    /// least 1: a zero here would wedge every adapter run forever, and the
    /// settings schema already rejects it.
    pub(crate) fn new(limit: u32) -> Self {
        let limit = limit.max(1);
        Self {
            permits: Arc::new(Semaphore::new(limit as usize)),
            limit,
        }
    }

    /// The configured cap.
    pub(crate) fn limit(&self) -> u32 {
        self.limit
    }

    /// Slots currently free (test/diagnostic view).
    #[cfg(test)]
    pub(crate) fn available(&self) -> usize {
        self.permits.available_permits()
    }

    /// Chains currently live: permits handed out and not yet returned. A permit
    /// is taken before the child is spawned and returned by the
    /// [`AdapterChild`] once the tree is reaped — so this spans the whole
    /// lifetime of every ephemeral chain, which is exactly the window the
    /// descendant-tree sampler needs to be watching (monorepo#2107).
    pub(crate) fn live(&self) -> usize {
        (self.limit as usize).saturating_sub(self.permits.available_permits())
    }

    /// Claim a slot, waiting at most `wait` for one to free up. `None` means
    /// the caller's budget expired while queued — the caller turns that into
    /// its own distinguishable queue-timeout error rather than spawning.
    pub(crate) async fn acquire(&self, wait: Duration) -> Option<OwnedSemaphorePermit> {
        // Fast path: a free slot costs no timer and no log line.
        if let Ok(permit) = self.permits.clone().try_acquire_owned() {
            return Some(permit);
        }
        tracing::debug!(
            limit = self.limit,
            wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
            "ephemeral adapter bound reached; queueing for a slot"
        );
        // `acquire_owned` only errors on a closed semaphore, which never
        // happens here (the bound outlives every caller) — treat it like a
        // queue timeout rather than panicking on an unreachable branch.
        tokio::time::timeout(wait, self.permits.clone().acquire_owned())
            .await
            .ok()?
            .ok()
    }
}

/// The process-wide bound, installed once at daemon startup from
/// `agents.maxConcurrentAdapters` ([`init_adapter_slots`]). Uninitialized —
/// in tests and in embedders that never call the installer — it falls back to
/// [`DEFAULT_MAX_CONCURRENT_ADAPTERS`], so the bound is never simply absent.
static ADAPTER_SLOTS: OnceLock<AdapterSlots> = OnceLock::new();

/// Install the daemon-wide adapter bound from settings. Returns `false` when a
/// bound was already installed (or already lazily defaulted by an earlier
/// spawn), leaving the existing one untouched — the setting applies on daemon
/// restart, like `agents.maxConcurrent`.
pub fn init_adapter_slots(limit: u32) -> bool {
    ADAPTER_SLOTS.set(AdapterSlots::new(limit)).is_ok()
}

/// The daemon-wide bound, defaulting on first use if startup never installed
/// one.
pub(crate) fn adapter_slots() -> &'static AdapterSlots {
    ADAPTER_SLOTS.get_or_init(|| AdapterSlots::new(DEFAULT_MAX_CONCURRENT_ADAPTERS))
}

/// The effective daemon-wide adapter cap. Reading it back is how a caller
/// (notably an e2e test) sizes work to the bound actually in force, rather
/// than to the value it asked [`init_adapter_slots`] for — which is ignored
/// when a bound was already installed.
#[must_use]
pub fn adapter_slot_limit() -> u32 {
    adapter_slots().limit()
}

/// Ephemeral adapter chains alive daemon-wide right now (monorepo#2107).
///
/// The `system.status` descendant-tree sampler polls this to decide whether a
/// process-table sweep is worth its cost: a non-zero answer means a burst is in
/// flight *now*, which is the only window in which a chain's memory can be
/// observed at all — measured, 16 concurrent one-shots take 6.97 GB and are
/// spawned and fully reaped inside 3.3 s.
///
/// Deliberately reads the bound without installing it, unlike
/// [`adapter_slot_limit`]: a lazy default here would let a caller that runs
/// before [`init_adapter_slots`] silently pin the shipped cap in place of the
/// configured one. No bound installed means no adapter has ever spawned, so
/// nothing is live.
pub fn live_adapters() -> usize {
    ADAPTER_SLOTS.get().map_or(0, AdapterSlots::live)
}

/// How to launch an ephemeral ACP adapter.
#[derive(Clone)]
pub(crate) struct AcpAdapterCommand {
    installed_cli: Option<intent_providers::installed_cli::InstalledCli>,
    installed: Option<Arc<PreparedInstalled>>,
    /// The selected named profile, resolved into the installed context
    /// before account lookup and source-home isolation (PROTOCOL §5.54).
    profile: Option<Arc<intent_acp::ProfileEnv>>,
    program: PathBuf,
    args: Vec<String>,
    envs: Vec<(String, OsString)>,
    envs_removed: Vec<String>,
    /// The `session/new` `cwd`, and the process cwd of a resolved binary.
    /// `None` means the system temp dir (the ephemeral default).
    cwd: Option<PathBuf>,
    /// npx-run adapters get the longer cold-install timeout budget and start
    /// in a neutral [`NpxLaunchDir`] rather than `cwd`.
    via_npx: bool,
    /// A resolved binary whose cold start downloads its runtime (DeepSeek
    /// Harness) gets the same extended budget as an npx cold install, so a
    /// first `models.list` does not time out mid-download.
    cold_start: bool,
    /// Parent of the per-launch [`NpxLaunchDir`]; `None` is the OS temp dir.
    npx_launch_root: Option<PathBuf>,
    /// Test-only widening of the `initialize` / `session/new` budgets (see
    /// [`Self::setup_budget`]). Compiled out of production builds.
    #[cfg(test)]
    setup_budget: Option<Duration>,
}

impl AcpAdapterCommand {
    pub(crate) fn is_codex(&self) -> bool {
        self.installed_cli == Some(intent_providers::installed_cli::InstalledCli::Codex)
    }

    fn command_in(&self, process_cwd: &std::path::Path) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(&self.program);
        command
            .args(&self.args)
            .current_dir(process_cwd)
            .env("PATH", enhanced_path(Some(&self.program)))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // A named profile of a provider without an installed context (Grok,
        // Droid, Auggie, Cursor) applies its overlay here, with its launch-only
        // API key home: above the inherited environment, below Intent's own
        // wiring (`envs`), as on a session launch. Installed CLIs carry the
        // profile in their prepared context instead.
        if self.installed_cli.is_none() {
            if let Some(profile) = &self.profile {
                let overlay = crate::agent_manager::local_launch_overlay(profile);
                overlay.apply_to_command(&mut command);
                if let Some(gemini_dir) = overlay.antigravity_gemini_dir() {
                    if !self.args.iter().any(|arg| arg == "--gemini-dir") {
                        command.args(["--gemini-dir", gemini_dir]);
                    }
                }
            }
        }
        for (key, value) in &self.envs {
            command.env(key, value);
        }
        for key in &self.envs_removed {
            command.env_remove(key);
        }
        // An inherited npm workspace selector (`npm_config_workspace` and its
        // case variants) makes npm reject `--workspaces=false` before the adapter
        // starts (intent-hq/intent#5738); scrub it after every env merge, for the
        // npx bootstrap only.
        if self.via_npx {
            let explicit = self.envs.iter().map(|(key, _)| key.as_str());
            for key in npm_workspace_selector_env_keys(explicit) {
                command.env_remove(key);
            }
        }
        // Strip macOS launchd's `XPC_FLAGS` so ephemeral adapter/npx probes
        // never inherit it and fail DNS lookup with `ENOTFOUND`.
        command.env_remove(LAUNCHD_XPC_FLAGS_ENV);
        #[cfg(unix)]
        command.process_group(0);
        // An ephemeral adapter chain (npx → adapter → provider CLI) competes
        // for CPU and disk like a session agent does, so it starts at the
        // same reduced priority and can never starve the daemon.
        intent_acp::AgentPriority::from_env().apply(&mut command);
        intent_core::workload::Workload::new(
            intent_core::workload::WorkloadKind::Adapter,
            "adapter chain",
        )
        .apply_pinned(&mut command);

        command
    }

    pub(crate) async fn prepare_installed(self) -> Result<Self, String> {
        let Some(cli) = self.installed_cli else {
            return Ok(self);
        };
        if self.installed.is_some() {
            return Ok(self);
        }
        let context = crate::installed_cli::InstalledContext::discover_or_bundled(
            cli,
            self.profile.clone(),
            true,
        )
        .await?;
        self.prepare_with_context(context).await
    }

    pub(crate) async fn prepare_installed_catalog(
        self,
    ) -> Result<Self, crate::installed_cli::DiscoveryError> {
        use crate::installed_cli::DiscoveryError;
        let cli = self
            .installed_cli
            .ok_or_else(|| DiscoveryError::other("catalog requires an installed CLI"))?;
        let context = crate::installed_cli::InstalledContext::discover_or_bundled(
            cli,
            self.profile.clone(),
            false,
        )
        .await?
        .with_catalog_fingerprint()
        .await
        .map_err(DiscoveryError::other)?;
        self.prepare_with_context(context)
            .await
            .map_err(DiscoveryError::other)
    }

    pub(crate) async fn prepare_with_context(
        mut self,
        context: crate::installed_cli::InstalledContext,
    ) -> Result<Self, String> {
        // A context discovered without this command's profile gets it here,
        // before the account home is read for isolation.
        let context = match (context.profile(), self.profile.clone()) {
            (None, Some(profile)) => {
                tokio::task::spawn_blocking(move || context.with_profile(Some(profile)))
                    .await
                    .map_err(|_| "installed CLI profile task failed")?
            }
            _ => context,
        };
        let cli = context.runtime.cli();
        self.installed_cli = Some(cli);
        let context_for_home = context.clone();
        let root = self.npx_launch_root.clone();
        let via_npx = self.via_npx;
        let (npx_dir, codex_home) = tokio::task::spawn_blocking(move || {
            let npx_dir = if via_npx {
                Some(Arc::new(NpxLaunchDir::create(root.as_deref())?))
            } else {
                None
            };
            let codex_home = if cli == intent_providers::installed_cli::InstalledCli::Codex {
                Some(Arc::new(crate::provider_models::isolated_codex_home(
                    context_for_home.codex_home().as_deref(),
                )?))
            } else {
                None
            };
            Ok::<_, std::io::Error>((npx_dir, codex_home))
        })
        .await
        .map_err(|_| "installed CLI isolation task failed")?
        .map_err(|e| format!("installed CLI isolation failed: {e}"))?;
        let cwd = npx_dir
            .as_ref()
            .map_or_else(|| self.working_dir(), |d| d.path().to_owned());
        let mut command = self.command_in(&cwd);
        if let Some(home) = &codex_home {
            command.env("CODEX_HOME", home.path());
        }
        context.apply(&mut command);
        // Own the profile until bounded version cleanup finishes, even if the
        // caller cancels while waiting for the version child.
        self.installed = Some(
            intent_core::caller::spawn_with_current_caller(async move {
                let dependency = crate::codex_diagnostics::process::ProbeDependency::hold((
                    npx_dir.clone(),
                    codex_home.clone(),
                ));
                // A confirmed-old installed CLI switches context and command
                // to Intent's bundled copy before anything is launched.
                let mut context = context;
                let mut command = command;
                let (identity, _) = context.select_launch(&command, Some(dependency)).await?;
                context.apply_selection(&mut command);
                let env = command
                    .as_std()
                    .get_envs()
                    .map(|(k, v)| (k.to_owned(), v.map(std::ffi::OsStr::to_owned)))
                    .collect();
                Ok::<_, String>(Arc::new(PreparedInstalled {
                    context,
                    identity,
                    env,
                    cwd,
                    npx_dir,
                    codex_home,
                }))
            })
            .await
            .map_err(|_| "installed CLI preparation task failed")??,
        );
        Ok(self)
    }

    pub(crate) fn installed_key(&self) -> Option<String> {
        self.installed
            .as_ref()
            .and_then(|p| p.context.key(&p.identity))
    }

    /// A variable of the prepared installed-CLI launch environment (the
    /// complete environment: the launch clears the inherited one).
    pub(crate) fn installed_env_var(&self, key: &str) -> Option<OsString> {
        let prepared = self.installed.as_ref()?;
        prepared
            .env
            .iter()
            .find(|(k, _)| k.as_os_str() == key)
            .and_then(|(_, v)| v.clone())
    }

    pub(crate) async fn installed_still_current(&self) -> bool {
        let Some(p) = self.installed.clone() else {
            return true;
        };
        let mut command = self.command_in(&p.cwd);
        p.apply(&mut command);
        intent_core::caller::spawn_with_current_caller(async move {
            p.context
                .still_current(
                    &p.identity,
                    &command,
                    crate::codex_diagnostics::process::ProbeDependency::hold(p.clone()),
                )
                .await
        })
        .await
        .unwrap_or(false)
    }

    pub(crate) async fn codex_auth_renewed(&self) -> bool {
        let Some(codex_home) = self.installed.as_ref().and_then(|p| p.codex_home.clone()) else {
            return false;
        };
        tokio::task::spawn_blocking(move || codex_home.auth_renewed())
            .await
            .unwrap_or(false)
    }

    pub(crate) fn probe_session_meta(&self) -> Option<Value> {
        (self.installed_cli == Some(intent_providers::installed_cli::InstalledCli::Claude))
            .then(|| {
                crate::complete_ops::one_shot_session_shape(
                    "claude-code",
                    "",
                    None,
                    crate::one_shot_acp::OneShotTools::None,
                )
                .1
            })
            .flatten()
    }

    /// Check the selected npx runtime before launch. Direct adapters never
    /// depend on npx, even when a stale installation is present on PATH.
    pub(crate) async fn check_npx_version(&self) -> intent_core::Result<()> {
        if self.via_npx {
            crate::npx_cli::check_npx_version(&self.program).await?;
        }
        Ok(())
    }

    /// Run a pinned npm package via `npx --workspaces=false -y <package>`
    /// (the same npm-isolation argv as `intent_acp::spawn::build_args`;
    /// the switch precedes the package because npx forwards everything after
    /// it to the adapter).
    pub(crate) fn npx(npx: PathBuf, package: &str) -> Self {
        Self {
            installed_cli: match package {
                intent_providers::CODEX_ACP_NPX_PACKAGE => {
                    Some(intent_providers::installed_cli::InstalledCli::Codex)
                }
                intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE => {
                    Some(intent_providers::installed_cli::InstalledCli::Claude)
                }
                _ => None,
            },
            installed: None,
            profile: None,
            program: npx,
            args: intent_acp::spawn::npx_run_args(package),
            envs: Vec::new(),
            envs_removed: Vec::new(),
            cwd: None,
            via_npx: true,
            cold_start: false,
            npx_launch_root: None,
            #[cfg(test)]
            setup_budget: None,
        }
    }

    /// Run a resolved adapter binary with the given args.
    pub(crate) fn binary(bin: PathBuf, args: Vec<String>) -> Self {
        Self {
            installed_cli: None,
            installed: None,
            profile: None,
            program: bin,
            args,
            envs: Vec::new(),
            envs_removed: Vec::new(),
            cwd: None,
            via_npx: false,
            cold_start: false,
            npx_launch_root: None,
            #[cfg(test)]
            setup_budget: None,
        }
    }

    /// Root the npx launch dir under `root` instead of the OS temp dir.
    #[cfg(all(test, unix))]
    pub(crate) fn npx_launch_root(mut self, root: PathBuf) -> Self {
        self.npx_launch_root = Some(root);
        self
    }

    /// Widen the setup budget to the npx cold-install budget for a resolved
    /// binary whose first run downloads its runtime before the ACP server can
    /// answer (DeepSeek Harness). Only the budget changes: an installed CLI
    /// still runs directly, never through npx.
    pub(crate) fn cold_start(mut self) -> Self {
        self.cold_start = true;
        self
    }

    /// Widen `initialize` and `session/new` to at least `per_stage` each, and
    /// the overall setup cap to at least their sum plus a grace; a budget
    /// already larger (npx) is kept. Real-adapter tests use this so a
    /// CPU-starved CI runner cold-starting Node does not trip the 4s
    /// production `initialize` limit. Later requests that reuse the
    /// `session/new` budget (model / effort application, Codex title confirm)
    /// are widened too. Test builds only.
    #[cfg(test)]
    pub(crate) fn setup_budget(mut self, per_stage: Duration) -> Self {
        self.setup_budget = Some(per_stage);
        self
    }

    /// `base` widened by the test-only [`Self::setup_budget`], if any.
    #[cfg(test)]
    fn widened(&self, base: Duration, per_stage: impl Fn(Duration) -> Duration) -> Duration {
        self.setup_budget.map_or(base, |b| base.max(per_stage(b)))
    }

    #[cfg(not(test))]
    #[inline]
    #[expect(
        clippy::unused_self,
        reason = "mirrors the test build, where `self` carries the override"
    )]
    fn widened(&self, base: Duration, _per_stage: impl Fn(Duration) -> Duration) -> Duration {
        base
    }

    /// Append extra launch arguments after the ones already assembled.
    pub(crate) fn args(mut self, extra: impl IntoIterator<Item = String>) -> Self {
        self.args.extend(extra);
        self
    }

    /// Pin the `session/new` `cwd` (and a resolved binary's working
    /// directory; see [`Self::working_dir`]). Callers that leave this unset
    /// get the system temp dir.
    #[cfg(all(test, unix))]
    pub(crate) fn cwd(mut self, dir: PathBuf) -> Self {
        self.cwd = Some(dir);
        self
    }

    /// The launch's `session/new` `cwd` — and, for a resolved binary, its
    /// process cwd. An npx launch's process cwd is its [`NpxLaunchDir`]
    /// instead (intent-hq/intent#5738): npm resolves its project root by
    /// walking up from the process cwd, and a workspace manifest there
    /// (`catalog:` specifiers, a matching `workspaces` glob, a project
    /// `.npmrc`) breaks `npx -y <adapter>` before the adapter can start.
    pub(crate) fn working_dir(&self) -> PathBuf {
        self.cwd.clone().unwrap_or_else(std::env::temp_dir)
    }

    /// Add an environment-variable override for the adapter child.
    pub(crate) fn env(mut self, key: impl Into<String>, value: impl Into<OsString>) -> Self {
        self.envs.push((key.into(), value.into()));
        self
    }

    /// Remove an environment variable from the adapter child's inherited env.
    pub(crate) fn env_remove(mut self, key: impl Into<String>) -> Self {
        self.envs_removed.push(key.into());
        self
    }

    /// Run this launch under a named profile's overlay (`None` = Default).
    /// Must be set before installed preparation.
    pub(crate) fn with_profile(mut self, profile: Option<Arc<intent_acp::ProfileEnv>>) -> Self {
        self.profile = profile;
        self
    }

    #[cfg(test)]
    pub(crate) fn program(&self) -> &std::path::Path {
        &self.program
    }

    #[cfg(test)]
    pub(crate) fn env_vars(&self) -> &[(String, OsString)] {
        &self.envs
    }

    #[cfg(test)]
    pub(crate) fn removed_env_vars(&self) -> &[String] {
        &self.envs_removed
    }

    /// Whether this launch uses the extended cold-install budget: an npx run
    /// (whose first invocation downloads the package) or a resolved binary
    /// marked [`Self::cold_start`] (whose first run downloads its runtime).
    fn extended_setup_budget(&self) -> bool {
        self.via_npx || self.cold_start
    }

    /// Per-request `initialize` budget for this launch.
    pub(crate) fn initialize_timeout(&self) -> Duration {
        let base = if self.extended_setup_budget() {
            NPX_INITIALIZE_TIMEOUT
        } else {
            INITIALIZE_TIMEOUT
        };
        self.widened(base, |b| b)
    }

    /// Per-request `session/new` budget for this launch.
    pub(crate) fn session_new_timeout(&self) -> Duration {
        let base = if self.extended_setup_budget() {
            NPX_SESSION_NEW_TIMEOUT
        } else {
            SESSION_NEW_TIMEOUT
        };
        self.widened(base, |b| b)
    }

    /// Cap on the whole setup phase (`initialize` + `session/new`) for this
    /// launch. The one-shot runner bounds its `session/prompt` phase
    /// separately with the caller's timeout.
    pub(crate) fn setup_timeout(&self) -> Duration {
        let base = if self.extended_setup_budget() {
            NPX_OVERALL_TIMEOUT
        } else {
            OVERALL_TIMEOUT
        };
        self.widened(base, |_| {
            self.initialize_timeout() + self.session_new_timeout() + SETUP_BUDGET_GRACE
        })
    }

    /// This launch's setup budgets as one value.
    pub(crate) fn setup_timeouts(&self) -> SetupTimeouts {
        SetupTimeouts {
            initialize: self.initialize_timeout(),
            session_new: self.session_new_timeout(),
            overall: self.setup_timeout(),
        }
    }
}

/// The staged setup budgets of an ephemeral adapter launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SetupTimeouts {
    pub initialize: Duration,
    pub session_new: Duration,
    pub overall: Duration,
}

impl SetupTimeouts {
    /// The budgets of a launch that is `extended` (an npx run or a cold-start
    /// binary) or not, as [`AcpAdapterCommand`] picks them.
    pub(crate) fn for_launch(extended: bool) -> Self {
        if extended {
            Self {
                initialize: NPX_INITIALIZE_TIMEOUT,
                session_new: NPX_SESSION_NEW_TIMEOUT,
                overall: NPX_OVERALL_TIMEOUT,
            }
        } else {
            Self {
                initialize: INITIALIZE_TIMEOUT,
                session_new: SESSION_NEW_TIMEOUT,
                overall: OVERALL_TIMEOUT,
            }
        }
    }
}

struct PreparedInstalled {
    context: crate::installed_cli::InstalledContext,
    identity: intent_providers::installed_cli::InstalledCliIdentity,
    env: Vec<(OsString, Option<OsString>)>,
    cwd: PathBuf,
    npx_dir: Option<Arc<NpxLaunchDir>>,
    codex_home: Option<Arc<crate::provider_models::IsolatedCodexHome>>,
}

impl PreparedInstalled {
    fn apply(&self, command: &mut tokio::process::Command) {
        command.env_clear().current_dir(&self.cwd);
        for (k, v) in &self.env {
            if let Some(v) = v {
                command.env(k, v);
            }
        }
    }
}

/// A spawned adapter: the child, its ACP connection, and the inbound
/// notification/request streams the caller drives.
pub(crate) struct SpawnedAdapter {
    /// The adapter process (reap with [`AdapterChild::reap`]).
    pub(crate) child: AdapterChild,
    /// The JSON-RPC connection over the child's piped stdio.
    pub(crate) conn: Connection,
    /// Agent → client notifications (`session/update`, …).
    pub(crate) notifications: mpsc::UnboundedReceiver<IncomingNotification>,
    /// Agent → client requests (`session/request_permission`, `fs/*`, …).
    pub(crate) requests: mpsc::UnboundedReceiver<IncomingRequest>,
}

/// What must outlive the adapter's whole process tree: the neutral directory
/// an npx launch runs in (intent-hq/intent#5738; `None` for resolved
/// binaries) and this run's slot in the daemon-wide bound. Released only
/// after a completed [`reap_child`] — group kill, bounded wait, descendant
/// sweep — never on the direct child's exit alone, since a reaped child can
/// leave descendants that still run in the directory (in its process group
/// or escaped from it).
struct HeldWhileLive {
    npx_launch_dir: Option<Arc<NpxLaunchDir>>,
    slot: OwnedSemaphorePermit,
    installed: Option<Arc<PreparedInstalled>>,
    preparation_guard: Option<crate::provider_preparation::LaunchGuard>,
}

/// The adapter process plus [`HeldWhileLive`], dereferencing to the
/// [`tokio::process::Child`] until reaped. Both [`Self::reap`] (the ordinary
/// end of a run) and [`Drop`] (a cancelled future, an early return, a panic)
/// move the child and the held resources into ONE owned cleanup task on the
/// current runtime — group kill, bounded wait, descendant sweep, and only
/// then the directory removal and slot release. `reap` awaits that task;
/// cancelling the awaiting caller leaves the task, and the descendant
/// snapshot it already took, running to completion (a second reap could not
/// rediscover escaped descendants once the leader is dead). When the task
/// cannot run or finish (no runtime, runtime shutting down) the directory is
/// retained on disk rather than deleted from under a possibly live tree, and
/// the child falls back to `kill_on_drop`.
pub(crate) struct AdapterChild {
    /// `None` once moved into the cleanup task by [`Self::reap`] or [`Drop`];
    /// dereferencing after `reap` panics.
    child: Option<tokio::process::Child>,
    /// The leader's pid at spawn, which is also its process-group id
    /// (`process_group(0)`). Kept separately because `Child::id()` is `None`
    /// once the leader has been waited — e.g. by [`observe_exit_status`]
    /// during exit attribution — while same-group descendants can still be
    /// running in the launch dir.
    spawn_pid: u32,
    /// `None` once moved into the cleanup task.
    held: Option<HeldWhileLive>,
}

impl AdapterChild {
    /// Reap the process tree ([`reap_child`]), then release the launch dir
    /// and the slot. The child is consumed: do not dereference afterwards.
    pub(crate) async fn reap(&mut self) {
        if let Some(cleanup) = self.start_cleanup() {
            let _ = cleanup.await;
        }
    }

    /// Move the child and the held resources into the owned cleanup task.
    /// `None` when there is nothing left to clean up or no runtime to run
    /// it on (then the dir is retained and the child left to `kill_on_drop`).
    fn start_cleanup(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        let (Some(held), Some(mut child)) = (self.held.take(), self.child.take()) else {
            return None;
        };
        let spawn_pid = self.spawn_pid;
        let HeldWhileLive {
            npx_launch_dir,
            slot,
            installed,
            preparation_guard,
        } = held;
        let launch_dir = RetainUnlessSwept(npx_launch_dir, installed);
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            drop(launch_dir);
            drop(child);
            drop(slot);
            return None;
        };
        // caller-binding: allow — reaps a child process; never reaches a capability gate
        Some(intent_core::caller::spawn_detached_on(
            &handle,
            async move {
                reap_child(&mut child, spawn_pid).await;
                launch_dir.remove();
                drop(child);
                drop(slot);
                drop(preparation_guard);
            },
        ))
    }
}

impl std::ops::Deref for AdapterChild {
    type Target = tokio::process::Child;

    fn deref(&self) -> &Self::Target {
        self.child
            .as_ref()
            .expect("adapter child is consumed by reap")
    }
}

impl std::ops::DerefMut for AdapterChild {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.child
            .as_mut()
            .expect("adapter child is consumed by reap")
    }
}

impl Drop for AdapterChild {
    fn drop(&mut self) {
        drop(self.start_cleanup());
    }
}

/// A launch dir travelling through the detached cleanup: [`Self::remove`]
/// deletes it once the tree has been reaped; dropping the wrapper any other
/// way (the cleanup future dropped unpolled on a shutting-down runtime, or
/// never scheduled at all) retains the directory instead of deleting it.
struct RetainUnlessSwept(Option<Arc<NpxLaunchDir>>, Option<Arc<PreparedInstalled>>);

impl RetainUnlessSwept {
    fn remove(mut self) {
        drop(self.0.take());
        drop(self.1.take());
    }
}

impl Drop for RetainUnlessSwept {
    fn drop(&mut self) {
        if let Some(dir) = self.0.take() {
            tracing::debug!(
                path = %dir.path().display(),
                "retaining npx launch dir: adapter cleanup could not finish"
            );
            std::mem::forget(dir);
        }
        if let Some(installed) = self.1.take() {
            // Its isolated auth profile must also survive an unfinished sweep.
            std::mem::forget(installed);
        }
    }
}

/// Why an adapter could not be started.
#[derive(Debug)]
pub(crate) enum SpawnError {
    /// No slot in the daemon-wide bound came free within the caller's budget:
    /// the run never spawned anything. Distinct from every in-run timeout so
    /// callers can report queueing pressure as itself (monorepo#2062).
    QueueTimeout { waited: Duration, limit: u32 },
    /// The adapter process could not be spawned.
    Spawn(String),
}

/// Claim a slot in the daemon-wide bound (waiting at most `queue_wait`), then
/// spawn the adapter with piped stdio, its own process group, and the
/// enhanced PATH, and wire an ACP [`Connection`] around it. Failures come back
/// as [`SpawnError`] so callers can map them onto their own error types. The
/// slot (and an npx launch dir) ride on the returned [`SpawnedAdapter`]'s
/// [`AdapterChild`] — released by its `reap`, or by the detached bounded
/// cleanup an early drop hands the child to, never before the tree is reaped.
pub(crate) async fn spawn_adapter(
    cmd: &AcpAdapterCommand,
    queue_wait: Duration,
) -> Result<SpawnedAdapter, SpawnError> {
    spawn_adapter_in(adapter_slots(), cmd, queue_wait).await
}

tokio::task_local! {
    /// Set around a spawn that must take a free adapter slot at once or fail.
    pub(crate) static NEVER_QUEUE: ();
}

/// [`spawn_adapter`] against a caller-supplied bound instead of the
/// process-global one. Production always goes through [`spawn_adapter`]; this
/// seam exists so a test can run against a private [`AdapterSlots`] and stay
/// insulated from slot pressure created by sibling tests sharing the global
/// bound (monorepo#2379).
pub(crate) async fn spawn_adapter_in(
    slots: &AdapterSlots,
    cmd: &AcpAdapterCommand,
    queue_wait: Duration,
) -> Result<SpawnedAdapter, SpawnError> {
    // A quick action a machine runs for an orchestrator never queues: it
    // takes a free slot now or is refused (node-link.md rule 5).
    let queue_wait = if NEVER_QUEUE.try_with(|()| ()).is_ok() {
        Duration::ZERO
    } else {
        queue_wait
    };
    let started = std::time::Instant::now();
    let Some(slot) = slots.acquire(queue_wait).await else {
        let waited = started.elapsed();
        tracing::warn!(
            limit = slots.limit(),
            waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
            program = %cmd.program.display(),
            "gave up waiting for an ephemeral adapter slot"
        );
        return Err(SpawnError::QueueTimeout {
            waited,
            limit: slots.limit(),
        });
    };
    let preparation_guard = if cmd.via_npx {
        let provider = intent_providers::ACP_PROVIDERS.iter().find(|provider| {
            provider
                .npx_only_package
                .is_some_and(|package| cmd.args.iter().any(|arg| arg == package))
        });
        if let Some(provider) = provider {
            crate::provider_preparation::before_launch(provider.id).await
        } else {
            None
        }
    } else {
        None
    };
    let prepared;
    let cmd = if cmd.installed_cli.is_some() && cmd.installed.is_none() {
        prepared = cmd
            .clone()
            .prepare_installed()
            .await
            .map_err(SpawnError::Spawn)?;
        &prepared
    } else {
        if let Some(selected) = cmd.installed.clone() {
            // Catalog commands may have been cached while no probe was needed.
            // Validate the original runtime again at the actual launch boundary.
            let mut command = cmd.command_in(&selected.cwd);
            selected.apply(&mut command);
            intent_core::caller::spawn_with_current_caller(async move {
                let (identity, _) = selected
                    .context
                    .observe_with_dependency(
                        &command,
                        Some(crate::codex_diagnostics::process::ProbeDependency::hold(
                            selected.clone(),
                        )),
                    )
                    .await?;
                if identity != selected.identity {
                    return Err(crate::provider_models::INSTALLED_SOURCE_CHANGED.to_owned());
                }
                Ok(())
            })
            .await
            .map_err(|_| SpawnError::Spawn("installed CLI validation task failed".into()))?
            .map_err(SpawnError::Spawn)?;
        }
        cmd
    };
    spawn_admitted_adapter(cmd, slot, preparation_guard).map_err(SpawnError::Spawn)
}

/// The spawn itself, once a slot is held. Split out so the bound and the
/// process plumbing stay separately readable; `slot` is moved into the
/// returned adapter and released with it.
fn spawn_admitted_adapter(
    cmd: &AcpAdapterCommand,
    slot: OwnedSemaphorePermit,
    preparation_guard: Option<crate::provider_preparation::LaunchGuard>,
) -> Result<SpawnedAdapter, String> {
    let npx_launch_dir = if let Some(installed) = &cmd.installed {
        installed.npx_dir.clone()
    } else if cmd.via_npx {
        Some(Arc::new(
            NpxLaunchDir::create(cmd.npx_launch_root.as_deref())
                .map_err(|e| format!("{}: npx launch dir: {e}", cmd.program.display()))?,
        ))
    } else {
        None
    };
    let process_cwd = npx_launch_dir
        .as_ref()
        .map_or_else(|| cmd.working_dir(), |dir| dir.path().to_path_buf());
    let mut command = cmd.command_in(&process_cwd);
    if let Some(installed) = &cmd.installed {
        installed.apply(&mut command);
    }
    if let Some(dir) = &npx_launch_dir {
        intent_acp::spawn::apply_npx_env_preload(
            command.as_std_mut(),
            dir.path(),
            cmd.installed.is_none(),
        );
    }

    let mut child = command
        .spawn()
        .map_err(|e| format!("{}: {e}", cmd.program.display()))?;
    intent_acp::AgentPriority::from_env()
        .warn_on_shortfall(child.id(), &cmd.program.display().to_string());
    let spawn_pid = child
        .id()
        .ok_or_else(|| format!("{}: spawned child has no pid", cmd.program.display()))?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| "child stdin not piped".to_string())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "child stdout not piped".to_string())?;
    let stderr = child
        .stderr
        .take()
        .map(|s| Box::new(s) as Box<dyn AsyncRead + Unpin + Send>);

    let (note_tx, notifications) = mpsc::unbounded_channel();
    let (req_tx, requests) = mpsc::unbounded_channel();
    let hooks = ConnectionHooks {
        notifications: Some(note_tx),
        requests: Some(req_tx),
        ..Default::default()
    };
    let conn = Connection::new(stdin, stdout, stderr, hooks);
    Ok(SpawnedAdapter {
        child: AdapterChild {
            child: Some(child),
            spawn_pid,
            held: Some(HeldWhileLive {
                npx_launch_dir,
                slot,
                installed: cmd.installed.clone(),
                preparation_guard,
            }),
        },
        conn,
        notifications,
        requests,
    })
}

/// The `initialize` params every ephemeral adapter run sends: no filesystem
/// capabilities, so the adapter never expects the client to serve `fs/*`.
pub(crate) fn initialize_params() -> Value {
    json!({
        "protocolVersion": 1,
        "clientInfo": { "name": "Intent", "version": env!("CARGO_PKG_VERSION") },
        "clientCapabilities": { "fs": { "readTextFile": false, "writeTextFile": false } },
    })
}

/// Bounded window to observe a crashed adapter's exit status and let the
/// stderr reader drain its final lines before attribution. A crashing child's
/// stdout close (the transport error that reports the crash) races both the
/// exit-status reap and the stderr drain, so a bare `try_wait` snapshot can
/// misattribute a genuine crash as a plain transport failure.
///
/// Latency cost: on a timeout with a hung (still-running) child,
/// `child.wait()` burns this full window before falling back to `try_wait`,
/// so a timed-out run takes ~500ms beyond its budget in production. Bounded
/// and error-path-only, so accepted.
const EXIT_OBSERVE_GRACE: Duration = Duration::from_millis(500);

/// Observe whether the adapter already exited, waiting briefly for both the
/// exit status and (on an unsuccessful exit) the child's final stderr lines
/// to land in the connection's ring buffer.
pub(crate) async fn observe_exit_status(
    child: &mut tokio::process::Child,
    conn: &Connection,
) -> Option<std::process::ExitStatus> {
    let status = match tokio::time::timeout(EXIT_OBSERVE_GRACE, child.wait()).await {
        Ok(Ok(status)) => Some(status),
        _ => child.try_wait().ok().flatten(),
    };
    if status.is_some_and(|s| !s.success()) {
        // The exited child's final stderr may still be in flight to the
        // reader task; wait briefly for the first line so the attribution
        // can carry it.
        let deadline = tokio::time::Instant::now() + EXIT_OBSERVE_GRACE;
        while conn.recent_stderr().is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    status
}

/// Character budget for captured stderr in an exit diagnostic. Large enough
/// for npm's cause/path plus boilerplate, while keeping warning strings bounded.
const STDERR_EXCERPT_MAX_CHARS: usize = 4_096;

/// The "adapter died" detail for an observed exit: `Some("<status>; stderr:
/// …")` when the child exited unsuccessfully, `None` when it is still running
/// or exited cleanly (a clean exit is a genuine empty/short result, not a
/// crash).
pub(crate) fn exited_detail(
    status: Option<std::process::ExitStatus>,
    stderr: &[String],
) -> Option<String> {
    let status = status?;
    if status.success() {
        return None;
    }
    let excerpt = match stderr_excerpt(stderr) {
        Some(t) => format!("; stderr: {t}"),
        None => String::new(),
    };
    Some(format!("{status}{excerpt}"))
}

/// Preserve captured lines in order, retaining both the beginning (often the
/// cause) and end (often a final error or log path) if they exceed the budget.
/// This is an excerpt of the connection's recent stderr, not a diagnosis: npm
/// ENOENT can mean a missing shell, package file, or many other things.
fn stderr_excerpt(stderr: &[String]) -> Option<String> {
    const TRUNCATED: &str = "\n[stderr truncated]\n";
    let joined = stderr
        .iter()
        .map(|line| line.trim())
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if joined.is_empty() {
        return None;
    }
    let count = joined.chars().count();
    if count <= STDERR_EXCERPT_MAX_CHARS {
        return Some(joined);
    }
    let available = STDERR_EXCERPT_MAX_CHARS - TRUNCATED.chars().count();
    let head_chars = available / 2;
    let tail_chars = available - head_chars;
    // Count Unicode scalar values, not bytes, so every cut remains valid UTF-8.
    let mut excerpt: String = joined.chars().take(head_chars).collect();
    excerpt.push_str(TRUNCATED);
    excerpt.extend(joined.chars().skip(count - tail_chars));
    Some(excerpt)
}

#[cfg(test)]
mod diagnostic_tests {
    use super::*;

    #[test]
    fn preserves_other_startup_errors_without_interpreting_them() {
        for cause in [
            "npm error syscall spawn /missing/custom-shell ENOENT",
            "Error: Cannot find module '@example/adapter'",
            "Error: EACCES: permission denied, open '/opt/adapter/config.json'",
            "Authentication failed: API key is missing",
            "adapter failed for an unknown reason",
        ] {
            let lines =
                [cause, "context one", "context two", "context three", "done"].map(str::to_owned);
            let excerpt = stderr_excerpt(&lines).unwrap();
            assert!(excerpt.contains(cause), "{excerpt}");
            assert!(excerpt.contains("done"), "{excerpt}");
            assert!(
                !excerpt.contains("cache"),
                "must not infer a cause: {excerpt}"
            );
        }
    }

    #[test]
    fn long_unicode_diagnostics_keep_both_ends_with_explicit_truncation() {
        // A single long line must obey the same budget as many lines, without
        // cutting UTF-8 code points or silently dropping the beginning.
        for stderr in [
            vec![format!(
                "startup cause {} final detail",
                "🦀é".repeat(5_000)
            )],
            std::iter::once("startup cause".to_owned())
                .chain((0..100).map(|_| "🦀é".repeat(100)))
                .chain(std::iter::once("final detail".to_owned()))
                .collect(),
        ] {
            let excerpt = stderr_excerpt(&stderr).unwrap();
            assert!(excerpt.starts_with("startup cause"), "beginning lost");
            assert!(excerpt.ends_with("final detail"), "end lost");
            assert!(excerpt.contains("[stderr truncated]"));
            assert!(excerpt.chars().count() <= 4_096);
            assert!(excerpt.contains("🦀é"));
        }
    }

    #[test]
    fn empty_stderr_has_no_excerpt() {
        assert_eq!(stderr_excerpt(&[]), None);
        assert_eq!(stderr_excerpt(&[" \t".into(), "\n".into()]), None);
        assert_eq!(stderr_excerpt(&["  boom  ".into()]), Some("boom".into()));
    }

    #[test]
    fn excerpts_within_budget_preserve_all_lines_and_unicode() {
        assert_eq!(
            stderr_excerpt(&["  first  ".into(), String::new(), "最後 🦀".into()]),
            Some("first\n最後 🦀".into())
        );
        for length in [4_095, 4_096] {
            let text = "🦀".repeat(length);
            assert_eq!(stderr_excerpt(std::slice::from_ref(&text)), Some(text));
        }
        let excerpt = stderr_excerpt(&["🦀".repeat(4_097)]).unwrap();
        assert_eq!(excerpt.chars().count(), 4_096);
        assert!(excerpt.contains("[stderr truncated]"));
    }

    #[cfg(unix)]
    #[test]
    fn absent_stderr_keeps_exit_status_and_clean_exit_has_no_diagnostic() {
        use std::os::unix::process::ExitStatusExt;
        let failure = std::process::ExitStatus::from_raw(7 << 8);
        assert_eq!(exited_detail(Some(failure), &[]), Some(failure.to_string()));
        let stderr = ["startup warning".into()];
        assert_eq!(
            exited_detail(Some(std::process::ExitStatus::from_raw(0)), &stderr),
            None
        );
        assert_eq!(exited_detail(None, &stderr), None);
    }
}

/// Grace window between SIGTERM and SIGKILL when reaping an adapter child
/// (mirrors `host_exec::TERM_GRACE` / `mcp_servers::reap`).
#[cfg(unix)]
const TERM_GRACE: Duration = Duration::from_millis(500);

/// Kill the adapter child and reap it. Signals the whole process group (the
/// child is its own group leader via `process_group(0)`, so `spawn_pid` —
/// its pid at spawn — is the group id) so grandchildren (e.g. `npx` →
/// `node`) die too, following the crate's SIGTERM → grace → SIGKILL pattern,
/// then waits briefly so the child does not linger as a zombie.
/// `kill_on_drop(true)` back-stops any wait timeout.
///
/// The group is signalled from `spawn_pid` rather than `Child::id()`: once
/// the leader has been waited (`id()` is `None`) same-group descendants can
/// still be running, and the group outlives its leader until its last member
/// exits. A `killpg` that finds no such group (`ESRCH`) ends the group stage
/// at once.
///
/// Group signalling alone is not enough: adapters can start MCP servers that
/// move into their OWN process groups, so descendants are snapshotted before
/// the kill and any survivors swept afterwards regardless of process group —
/// see `intent_acp::descendant_sweep` for the shared backstop and its
/// snapshot-before-kill rationale. The snapshot is taken only while the
/// leader is unreaped: a reaped leader's descendants have already reparented
/// (nothing to find), and its pid may already be reused.
pub(crate) async fn reap_child(child: &mut tokio::process::Child, spawn_pid: u32) {
    #[cfg(not(unix))]
    let _ = spawn_pid;
    #[cfg(unix)]
    let descendants = if child.id().is_some() {
        descendant_pids(spawn_pid).await
    } else {
        Vec::new()
    };
    #[cfg(unix)]
    {
        use nix::sys::signal::{killpg, Signal};
        use nix::unistd::Pid;
        let pgid = Pid::from_raw(spawn_pid.cast_signed());
        if killpg(pgid, Signal::SIGTERM).is_ok() {
            tokio::time::sleep(TERM_GRACE).await;
            // Reap the leader first so a zombie leader does not keep the
            // group "present"; any remaining member is then killed.
            let _ = child.try_wait();
            if killpg(pgid, None).is_ok() {
                let _ = killpg(pgid, Signal::SIGKILL);
            }
        }
    }
    let _ = child.kill().await;
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
    #[cfg(unix)]
    sweep_escaped_descendants(&descendants).await;
}

#[cfg(test)]
mod setup_budget_tests {
    use super::*;

    fn budgets(cmd: &AcpAdapterCommand) -> [Duration; 3] {
        [
            cmd.initialize_timeout(),
            cmd.session_new_timeout(),
            cmd.setup_timeout(),
        ]
    }

    /// Production launches keep the real-user budgets: the override exists
    /// for slow test runners only and must not leak into either launch kind.
    #[test]
    fn production_launches_keep_their_budgets() {
        let resolved = AcpAdapterCommand::binary(PathBuf::from("adapter"), Vec::new());
        assert_eq!(
            budgets(&resolved),
            [
                Duration::from_secs(4),
                Duration::from_secs(10),
                Duration::from_secs(15)
            ]
        );
        let npx = AcpAdapterCommand::npx(PathBuf::from("npx"), "@scope/adapter@1.0.0");
        assert_eq!(
            budgets(&npx),
            [
                Duration::from_secs(45),
                Duration::from_secs(20),
                Duration::from_secs(70)
            ]
        );
    }

    /// A resolved binary whose cold start downloads its runtime keeps the
    /// extended budget so a first `models.list` is not cut short mid-download,
    /// while a plain binary keeps the short budget.
    #[test]
    fn cold_start_extends_a_resolved_binarys_budget() {
        let cold = AcpAdapterCommand::binary(PathBuf::from("dsh"), Vec::new()).cold_start();
        assert_eq!(
            budgets(&cold),
            [
                Duration::from_secs(45),
                Duration::from_secs(20),
                Duration::from_secs(70)
            ]
        );
        let plain = AcpAdapterCommand::binary(PathBuf::from("dsh"), Vec::new());
        assert_eq!(
            budgets(&plain),
            [
                Duration::from_secs(4),
                Duration::from_secs(10),
                Duration::from_secs(15)
            ]
        );
    }

    /// The override widens both stages, and the overall cap covers their sum
    /// so it cannot cut a slow-but-healthy setup short.
    #[test]
    fn setup_budget_widens_every_setup_stage() {
        let per_stage = Duration::from_secs(30);
        let resolved =
            AcpAdapterCommand::binary(PathBuf::from("adapter"), Vec::new()).setup_budget(per_stage);
        assert_eq!(
            budgets(&resolved),
            [per_stage, per_stage, Duration::from_secs(62)]
        );
    }

    /// The override never narrows: npx keeps its longer cold-install
    /// `initialize` budget, and the overall cap still covers the stage sum.
    #[test]
    fn setup_budget_never_narrows_a_larger_budget() {
        let npx = AcpAdapterCommand::npx(PathBuf::from("npx"), "@scope/adapter@1.0.0")
            .setup_budget(Duration::from_secs(30));
        assert_eq!(
            budgets(&npx),
            [
                Duration::from_secs(45),
                Duration::from_secs(30),
                Duration::from_secs(77)
            ]
        );
    }
}

/// Unit tests for the daemon-wide adapter bound itself (monorepo#2062).
/// These build their own [`AdapterSlots`] rather than touching the process
/// global, so they say nothing about — and are unaffected by — whatever the
/// rest of the binary installed.
#[cfg(test)]
mod slot_tests {
    use super::*;

    /// Probes, test prompts and one-shots of a provider without an installed
    /// context run a named profile's overlay: its keys set, its unsets
    /// removed, and Intent's own wiring (`env`) still on top.
    #[test]
    fn profile_overlay_applies_to_adapters_without_an_installed_context() {
        let profile = intent_acp::ProfileEnv::new(
            "droid@work",
            "f1",
            vec![
                ("FACTORY_API_KEY".into(), Some("fk-profile".into())),
                ("FORCE_COLOR".into(), Some("1".into())),
                ("HTTPS_PROXY".into(), None),
            ],
        );
        let cmd = AcpAdapterCommand::binary(PathBuf::from("droid"), Vec::new())
            .env("FORCE_COLOR", "0")
            .with_profile(Some(Arc::new(profile)));
        let command = cmd.command_in(&std::env::temp_dir());
        let envs: std::collections::BTreeMap<_, _> = command
            .as_std()
            .get_envs()
            .map(|(k, v)| (k.to_owned(), v.map(std::ffi::OsStr::to_owned)))
            .collect();
        let get = |key: &str| envs.get(std::ffi::OsStr::new(key)).cloned();
        assert_eq!(get("FACTORY_API_KEY"), Some(Some("fk-profile".into())));
        assert_eq!(get("FORCE_COLOR"), Some(Some("0".into())));
        assert_eq!(get("HTTPS_PROXY"), Some(None));
        let plain = AcpAdapterCommand::binary(PathBuf::from("droid"), Vec::new())
            .command_in(&std::env::temp_dir());
        assert!(!plain
            .as_std()
            .get_envs()
            .any(|(k, _)| k == "FACTORY_API_KEY"));
    }

    #[test]
    fn adapter_command_scrubs_launchd_xpc_flags() {
        let npx_cmd = AcpAdapterCommand::npx(
            PathBuf::from("/usr/local/bin/npx"),
            intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE,
        )
        .env(LAUNCHD_XPC_FLAGS_ENV, "0x2");
        let built = npx_cmd.command_in(&std::env::temp_dir());
        assert!(built
            .as_std()
            .get_envs()
            .any(|(k, v)| k == LAUNCHD_XPC_FLAGS_ENV && v.is_none()));

        let bin_cmd = AcpAdapterCommand::binary(PathBuf::from("droid"), Vec::new())
            .command_in(&std::env::temp_dir());
        assert!(bin_cmd
            .as_std()
            .get_envs()
            .any(|(k, v)| k == LAUNCHD_XPC_FLAGS_ENV && v.is_none()));
    }

    /// The bound admits exactly `limit` holders at once; the next caller waits
    /// and is admitted the moment a permit drops (which, in the real runner,
    /// is after the previous child has been reaped).
    #[tokio::test]
    async fn slots_admit_the_limit_then_queue_until_one_is_released() {
        let slots = AdapterSlots::new(2);
        let first = slots.acquire(Duration::from_secs(5)).await.expect("1st");
        let second = slots.acquire(Duration::from_secs(5)).await.expect("2nd");
        assert_eq!(slots.available(), 0, "both slots are held");

        // A third caller cannot get in while both are held...
        assert!(
            slots.acquire(Duration::from_millis(50)).await.is_none(),
            "third caller must not be admitted over the limit"
        );
        // ...but does as soon as one is returned.
        drop(first);
        assert!(
            slots.acquire(Duration::from_secs(5)).await.is_some(),
            "a released slot must admit the queued caller"
        );
        drop(second);
    }

    /// A queued caller waits out its whole budget before giving up — it does
    /// not fail fast — so a burst that drains in time still completes.
    #[tokio::test]
    async fn queued_caller_waits_its_budget_before_giving_up() {
        let slots = AdapterSlots::new(1);
        let held = slots.acquire(Duration::from_secs(5)).await.expect("held");
        let started = std::time::Instant::now();
        assert!(slots.acquire(Duration::from_millis(300)).await.is_none());
        assert!(
            started.elapsed() >= Duration::from_millis(250),
            "gave up after {:?}, before the budget elapsed",
            started.elapsed()
        );
        drop(held);
    }

    /// `live()` is what tells the `system.status` sampler a burst is in flight
    /// (monorepo#2107), so it has to track held permits exactly: zero when the
    /// bound is untouched, one per chain that has spawned and not been reaped,
    /// and back to zero once they are.
    #[tokio::test]
    async fn live_counts_chains_that_hold_a_slot() {
        let slots = AdapterSlots::new(4);
        assert_eq!(slots.live(), 0, "no chain has spawned yet");
        let first = slots.acquire(Duration::from_secs(5)).await.expect("1st");
        let second = slots.acquire(Duration::from_secs(5)).await.expect("2nd");
        assert_eq!(slots.live(), 2);
        drop(first);
        assert_eq!(slots.live(), 1, "a reaped chain stops counting");
        drop(second);
        assert_eq!(slots.live(), 0);
    }

    /// A zero limit would wedge every adapter run forever; the schema rejects
    /// it, and the type refuses it as a second line of defence.
    #[tokio::test]
    async fn zero_limit_is_clamped_to_one_rather_than_deadlocking() {
        let slots = AdapterSlots::new(0);
        assert_eq!(slots.limit(), 1);
        assert!(slots.acquire(Duration::from_millis(50)).await.is_some());
    }

    /// The global is never *absent*: an embedder that skips
    /// [`init_adapter_slots`] gets the shipped default rather than an
    /// unbounded spawn, and no path can leave it at zero or above the schema
    /// ceiling.
    ///
    /// Deliberately asserts only the invariant, not a specific number: the
    /// global is a `OnceLock` shared by every test in this binary, so under a
    /// single-process runner whichever test touches it first decides its
    /// value, and pinning `== DEFAULT` here would make the suite depend on
    /// unspecified test ordering. The exact fallback value is pinned
    /// deterministically instead by `settings::tests::
    /// max_concurrent_adapters_catalog_entry_and_resolver` (resolver) and
    /// `settings_file::tests::max_concurrent_adapters_defaults_and_template_round_trip`
    /// (schema), neither of which touches global state.
    #[tokio::test]
    async fn global_bound_is_always_installed_and_in_range() {
        let limit = adapter_slots().limit();
        assert!(
            limit > 0 && limit <= intent_core::config::MAX_CONCURRENT_ADAPTERS_LIMIT,
            "the daemon-wide bound must always be a usable cap, got {limit}"
        );
        assert_eq!(
            limit,
            adapter_slot_limit(),
            "the public accessor must report the same bound the spawner uses"
        );
    }
}

#[cfg(all(test, unix))]
mod reap_tests {
    use super::*;

    // Table-walk unit tests for the sweep live with the shared helper in
    // `intent_acp::descendant_sweep`; this module keeps the adapter-level
    // integration regression.

    /// Ephemeral adapter runs (model probe, one-shot completion) start at
    /// the same reduced CPU + IO priority as session agents: before this,
    /// `command_in` spawned them at the daemon's own priority.
    #[cfg(unix)]
    #[tokio::test]
    async fn command_in_starts_adapter_at_reduced_priority() {
        let cmd = AcpAdapterCommand::binary(
            PathBuf::from("sh"),
            vec!["-c".into(), "exec sleep 30".into()],
        );
        let mut command = cmd.command_in(&std::env::temp_dir());
        let child = command.spawn().expect("spawn sh");
        let pid = child.id().expect("child pid");
        let priority = intent_acp::AgentPriority::from_env();
        assert_eq!(priority.shortfall(pid), None);
        if priority.nice_increment > 0 {
            // SAFETY: plain syscall wrappers with no pointer arguments.
            let (own, got) = unsafe {
                (
                    libc::getpriority(libc::PRIO_PROCESS, 0),
                    libc::getpriority(libc::PRIO_PROCESS, pid as libc::id_t),
                )
            };
            assert!(
                got > own || own >= 19,
                "adapter child nice {got} not below daemon nice {own}"
            );
        }
        drop(child);
    }

    #[expect(clippy::similar_names)] // pid/pgid are the POSIX terms
    /// Regression for the live escape: an MCP-server-style grandchild that
    /// moves into its OWN process group survives `killpg` on the adapter
    /// group (observed: codex-acp's auggie ran with pgid == its own pid); the
    /// descendant sweep must still reap it. Mirrors intent-acp's
    /// `kill_reaps_grandchildren_via_process_group`, except the grandchild
    /// escapes the group via `set -m` job control (background jobs become
    /// their own group leaders).
    #[tokio::test]
    async fn reap_child_sweeps_grandchild_in_foreign_process_group() {
        use nix::unistd::{getpgid, Pid};

        let pidfile =
            std::env::temp_dir().join(format!("intent-probe-sweep-{}.pid", uuid::Uuid::new_v4()));
        let mut command = tokio::process::Command::new("bash");
        command
            .arg("-c")
            .arg(r#"set -m; sleep 300 & echo $! > "$INTENT_TEST_PIDFILE"; wait"#)
            .env("INTENT_TEST_PIDFILE", &pidfile)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        command.process_group(0);
        let mut child = command.spawn().expect("spawn bash child");

        let mut grandchild_pid = None;
        for _ in 0..250 {
            if let Ok(s) = tokio::fs::read_to_string(&pidfile).await {
                if let Ok(pid) = s.trim().parse::<i32>() {
                    grandchild_pid = Some(pid);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let grandchild_pid = grandchild_pid.expect("grandchild pid written");

        // Prove the grandchild actually escaped the adapter's process group —
        // otherwise killpg would reach it and the test would be vacuous.
        let leader_pid = child.id().expect("child pid");
        let child_pgid =
            getpgid(Some(Pid::from_raw(leader_pid.cast_signed()))).expect("child pgid");
        let grandchild_pgid =
            getpgid(Some(Pid::from_raw(grandchild_pid))).expect("grandchild pgid");
        assert_ne!(
            grandchild_pgid, child_pgid,
            "grandchild must be in a foreign process group for this regression test"
        );

        // Distinct failure signal for the snapshot path: if `ps` stalls past
        // its budget on a loaded runner the snapshot comes back empty and the
        // sweep silently no-ops — fail here, not at the terminal panic below.
        let snapshot = descendant_pids(leader_pid).await;
        assert!(
            snapshot.contains(&grandchild_pid),
            "descendant snapshot {snapshot:?} must include grandchild {grandchild_pid} \
             (empty/partial snapshot ⇒ `ps` walk failed, not the sweep)"
        );

        reap_child(&mut child, leader_pid).await;
        tokio::fs::remove_file(&pidfile).await.ok();

        // `kill(pid, 0)` returns ESRCH once the pid is gone (the grandchild
        // is not our direct child, so init reaps it after the sweep's kill).
        for _ in 0..100 {
            if nix::sys::signal::kill(Pid::from_raw(grandchild_pid), None).is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("grandchild pid {grandchild_pid} still alive after reap_child sweep");
    }
}

/// intent-hq/intent#5738 for the ephemeral launcher: an npx-run adapter
/// (model probes, one-shot completions) starts npx in a neutral launch dir,
/// never in the caller's workspace, while `working_dir()` — the `session/new`
/// `cwd` — is untouched. Shared fake-npx helpers are `pub(crate)` for the
/// one-shot runner's end-to-end regression.
#[cfg(all(test, unix))]
pub(crate) mod npx_launch_tests {
    use super::*;
    use crate::test_support::test_tempdir;
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    /// A workspace fixture reproducing the intent-hq/intent#5738 failure mode:
    /// a pnpm/Bun workspace whose `package.json` uses `catalog:` specifiers.
    /// The directory name carries a space so the ACP cwd path shape is
    /// exercised.
    pub(crate) fn catalog_workspace(tmp: &Path) -> PathBuf {
        let workspace = tmp.join("bun workspace");
        std::fs::create_dir(&workspace).unwrap();
        std::fs::write(
            workspace.join("package.json"),
            r#"{"name":"catalog-workspace","private":true,"dependencies":{"zod":"catalog:"}}"#,
        )
        .unwrap();
        std::fs::write(
            workspace.join("pnpm-workspace.yaml"),
            "packages:\n  - packages/*\ncatalog:\n  zod: ^3.23.0\n",
        )
        .unwrap();
        workspace
    }

    /// The fake `npx`: records its cwd and that directory's entries to
    /// `$INTENTD_FAKE_NPX_REPORT` (atomically), then mirrors npm's project-root
    /// discovery (`@npmcli/config` `loadLocalPrefix`): the nearest
    /// `package.json` up from the cwd, and — unless `--workspaces=false` /
    /// `--no-workspaces` precedes the package positional — an ancestor manifest
    /// declaring `workspaces` instead. It fails like npm when that root's
    /// manifest uses `catalog:` (`EUNSUPPORTEDPROTOCOL`, exit 1) or its `.npmrc`
    /// names a `script-shell` that does not exist (`ENOENT`, exit 254).
    /// Otherwise it execs `node $INTENTD_FAKE_NPX_ADAPTER` when set (the
    /// "installed" adapter), else exits 0. Never downloads anything.
    const FAKE_NPX_SCRIPT: &str = r#"#!/bin/sh
{ printf '%s\n' "$PWD"; ls -A; } > "$INTENTD_FAKE_NPX_REPORT.tmp" && mv "$INTENTD_FAKE_NPX_REPORT.tmp" "$INTENTD_FAKE_NPX_REPORT"
no_ws=0
for a in "$@"; do
  case "$a" in
    --) break ;;
    --workspaces=false|--no-workspaces) no_ws=1 ;;
    -*) ;;
    *) break ;;
  esac
done
root=""
d="$PWD"
while :; do
  if [ -e "$d/package.json" ]; then
    if [ -z "$root" ]; then
      root="$d"
      [ "$no_ws" = 1 ] && break
    elif grep -q '"workspaces"' "$d/package.json"; then
      root="$d"
      break
    fi
  fi
  [ "$d" = / ] && break
  d=$(dirname "$d")
done
if [ -n "$root" ]; then
  if grep -q 'catalog:' "$root/package.json"; then
    echo 'npm error code EUNSUPPORTEDPROTOCOL' >&2
    echo 'npm error Unsupported URL Type "catalog:": catalog:' >&2
    exit 1
  fi
  shell=$(sed -n 's/^script-shell=//p' "$root/.npmrc" 2>/dev/null)
  if [ -n "$shell" ] && [ ! -x "$shell" ]; then
    echo 'npm error code ENOENT' >&2
    echo "npm error enoent spawn $shell ENOENT" >&2
    exit 254
  fi
fi
if [ -n "$INTENTD_FAKE_NPX_ADAPTER" ]; then
  exec node "$INTENTD_FAKE_NPX_ADAPTER"
fi
exit 0
"#;

    /// Write [`FAKE_NPX_SCRIPT`] as an executable `npx` into `dir`.
    pub(crate) fn write_fake_npx(dir: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let npx = dir.join("npx");
        std::fs::write(&npx, FAKE_NPX_SCRIPT).unwrap();
        std::fs::set_permissions(&npx, std::fs::Permissions::from_mode(0o755)).unwrap();
        npx
    }

    /// Poll `report` until the fake npx has renamed it into place: the cwd it
    /// ran in and the names of that directory's entries.
    pub(crate) async fn read_npx_report(report: &Path) -> (PathBuf, Vec<String>) {
        for _ in 0..400 {
            if let Ok(s) = tokio::fs::read_to_string(report).await {
                let mut lines = s.lines();
                if let Some(cwd) = lines.next() {
                    return (PathBuf::from(cwd), lines.map(str::to_owned).collect());
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("fake npx never reported its cwd to {}", report.display());
    }

    /// The launch dir holds exactly the private sentinel `package.json` that
    /// makes it npm's nearest project root, and Intent's npm-env preload.
    pub(crate) fn assert_neutral_launch_dir(npx_cwd: &Path, entries: &[String]) {
        assert_eq!(
            entries,
            [intent_acp::spawn::NPX_ENV_PRELOAD_FILE, "package.json"],
            "npx launch dir {} must hold only the sentinel manifest and the preload",
            npx_cwd.display()
        );
        let sentinel: Value =
            serde_json::from_str(&std::fs::read_to_string(npx_cwd.join("package.json")).unwrap())
                .expect("sentinel package.json is JSON");
        assert_eq!(sentinel["private"], json!(true), "{sentinel}");
        assert!(
            sentinel.get("dependencies").is_none() && sentinel.get("workspaces").is_none(),
            "sentinel must not declare dependencies or workspaces: {sentinel}"
        );
    }

    /// Seed `ancestor` (an ancestor of the npx launch root at
    /// `ancestor/.intent/agent-configs`) with the intent-hq/intent#5738
    /// fixture: a `catalog:` manifest whose `workspaces` glob matches every
    /// launch dir, plus a `.npmrc` whose `script-shell` does not exist.
    fn seed_matching_workspace_ancestor(ancestor: &Path) -> PathBuf {
        let launch_root = ancestor.join(".intent").join("agent-configs");
        std::fs::create_dir_all(&launch_root).unwrap();
        std::fs::write(
            ancestor.join("package.json"),
            r#"{"name":"catalog-parent","private":true,"workspaces":[".intent/agent-configs/*"],"dependencies":{"zod":"catalog:"}}"#,
        )
        .unwrap();
        std::fs::write(
            ancestor.join(".npmrc"),
            "script-shell=/intentd-test-nonexistent-shell\nregistry=http://127.0.0.1:9/\n",
        )
        .unwrap();
        launch_root
    }

    /// The npx argv is pinned: the workspaces switch precedes `-y <package>`
    /// (npx forwards everything after the package to the adapter), and extra
    /// launch args land after the package.
    #[test]
    fn npx_command_disables_workspace_root_adoption_ahead_of_the_package() {
        let cmd = AcpAdapterCommand::npx(PathBuf::from("/usr/bin/npx"), "codex-acp@1.2.3")
            .args(["--model".to_string(), "gpt".to_string()]);
        let mut expected = intent_acp::spawn::npx_run_args("codex-acp@1.2.3");
        expected.extend(["--model".to_owned(), "gpt".to_owned()]);
        assert_eq!(cmd.args, expected);
        assert!(cmd.via_npx);
        let bin = AcpAdapterCommand::binary(PathBuf::from("/opt/codex-acp"), vec!["a".into()]);
        assert_eq!(bin.args, ["a"], "direct binaries take no npx switches");
    }

    /// An npx launch from inside a `catalog:` workspace runs npx in a neutral
    /// launch dir (so npm never sees the workspace manifest) while
    /// `working_dir()` — what `session/new` receives — stays the workspace;
    /// the launch dir is removed once the spawned adapter is reaped.
    #[tokio::test]
    async fn npx_adapter_runs_outside_the_workspace_and_keeps_it_as_session_cwd() {
        let tmp = test_tempdir("intent-adapter-npx-");
        let workspace = catalog_workspace(tmp.path());
        let report = tmp.path().join("npx-report");
        let npx = write_fake_npx(tmp.path());
        let cmd = AcpAdapterCommand::npx(npx, "claude-agent-acp@0.0.0-test")
            .cwd(workspace.clone())
            .env("INTENTD_FAKE_NPX_REPORT", report.as_os_str());

        let slots = AdapterSlots::new(1);
        let mut adapter = spawn_adapter_in(&slots, &cmd, Duration::from_secs(5))
            .await
            .expect("spawn fake npx");
        let (npx_cwd, entries) = read_npx_report(&report).await;
        let status = adapter.child.wait().await.expect("wait fake npx");
        assert!(
            status.success(),
            "npx must not see the workspace package.json (exit {status:?})"
        );
        assert_ne!(npx_cwd, workspace, "npx ran inside the workspace");
        assert!(
            !npx_cwd.starts_with(&workspace),
            "npx cwd {} is under the workspace",
            npx_cwd.display()
        );
        assert_neutral_launch_dir(&npx_cwd, &entries);
        assert_eq!(cmd.working_dir(), workspace, "session cwd untouched");
        assert!(npx_cwd.is_dir(), "launch dir lives as long as the adapter");
        adapter.child.reap().await;
        assert!(
            !npx_cwd.exists(),
            "launch dir {} must be removed once the adapter is reaped",
            npx_cwd.display()
        );
    }

    /// The launch root's own ancestors cannot reach the launch either: an
    /// ancestor `package.json` whose `workspaces` glob matches the launch dir
    /// (with a broken `.npmrc`) must not be adopted as npm's project root.
    #[tokio::test]
    async fn npx_adapter_is_isolated_from_the_launch_roots_ancestors() {
        let tmp = test_tempdir("intent-adapter-npx-ancestor-");
        let workspace = tmp.path().join("plain workspace");
        std::fs::create_dir(&workspace).unwrap();
        let launch_root = seed_matching_workspace_ancestor(&tmp.path().join("home"));
        let report = tmp.path().join("npx-report");
        let npx = write_fake_npx(tmp.path());
        let cmd = AcpAdapterCommand::npx(npx, "claude-agent-acp@0.0.0-test")
            .cwd(workspace)
            .npx_launch_root(launch_root.clone())
            .env("INTENTD_FAKE_NPX_REPORT", report.as_os_str());

        let slots = AdapterSlots::new(1);
        let mut adapter = spawn_adapter_in(&slots, &cmd, Duration::from_secs(5))
            .await
            .expect("spawn fake npx");
        let (npx_cwd, entries) = read_npx_report(&report).await;
        let status = adapter.child.wait().await.expect("wait fake npx");
        assert!(
            npx_cwd.starts_with(&launch_root),
            "npx cwd {} is not under the launch root {}",
            npx_cwd.display(),
            launch_root.display()
        );
        assert!(
            status.success(),
            "npx must not adopt the launch root's ancestor workspace manifest (exit {status:?})"
        );
        assert_neutral_launch_dir(&npx_cwd, &entries);
    }

    /// Control: a resolved binary keeps `working_dir()` as its process cwd and
    /// takes no launch dir — the isolation is npx-only.
    #[tokio::test]
    async fn binary_adapter_keeps_the_pinned_cwd_as_its_process_cwd() {
        let tmp = test_tempdir("intent-adapter-bin-cwd-");
        let workspace = catalog_workspace(tmp.path());
        let report = tmp.path().join("bin-report");
        let cmd = AcpAdapterCommand::binary(
            PathBuf::from("sh"),
            vec!["-c".into(), "pwd > \"$INTENTD_BIN_REPORT\"".into()],
        )
        .cwd(workspace.clone())
        .env("INTENTD_BIN_REPORT", report.as_os_str());

        let slots = AdapterSlots::new(1);
        let mut adapter = spawn_adapter_in(&slots, &cmd, Duration::from_secs(5))
            .await
            .expect("spawn sh");
        assert!(adapter.child.wait().await.expect("wait sh").success());
        let pwd = std::fs::read_to_string(&report).expect("sh reported its cwd");
        assert_eq!(
            intent_core::canonicalize(pwd.trim()).unwrap(),
            intent_core::canonicalize(&workspace).unwrap()
        );
    }

    /// A local, dependency-less npm package whose `bin` records `process.cwd()`
    /// into `$ADAPTER_REPORT`, then stays alive on stdin — what
    /// `npx -y <this path>` resolves offline, standing in for a pinned adapter.
    fn local_adapter_package(dir: &Path) -> PathBuf {
        let adapter = dir.join("adapter");
        std::fs::create_dir_all(&adapter).unwrap();
        std::fs::write(
            adapter.join("package.json"),
            r#"{"name":"intentd-test-adapter","version":"1.0.0","bin":{"intentd-test-adapter":"cli.js"}}"#,
        )
        .unwrap();
        std::fs::write(
            adapter.join("cli.js"),
            "#!/usr/bin/env node\n\
             require('fs').writeFileSync(process.env.ADAPTER_REPORT, 'ADAPTER_STARTED ' + process.cwd() + '\\n');\n\
             process.stdin.resume();\n",
        )
        .unwrap();
        adapter
    }

    /// intent-hq/intent#5738 against the REAL npm CLI (fake npx scripts only
    /// approximate `@npmcli/config`): under an ancestor whose `workspaces` glob
    /// matches the launch dirs and whose `.npmrc` sets a nonexistent
    /// `script-shell`, an ephemeral `npx -y <adapter>` must still start the
    /// adapter from a first launch dir (without the workspaces flag npm adopts
    /// the ancestor and dies with `ENOENT`, exit 254) and from a second one
    /// while the first is still alive (two same-named sentinels would be
    /// rejected as duplicate workspaces, exit 1). Offline, with private
    /// user/global npmrc and cache; skips without `npx`.
    #[tokio::test]
    async fn real_npx_adapter_ignores_matching_ancestor_workspaces_and_sibling_launch_dirs() {
        let Some(npx) = intent_providers::resolve_on_path("npx") else {
            eprintln!("skipping real-npx ephemeral adapter regression: npx not on PATH");
            return;
        };
        let tmp = test_tempdir("intent-adapter-npx-real-");
        let workspace = tmp.path().join("plain workspace");
        std::fs::create_dir(&workspace).unwrap();
        let home = tmp.path().join("clean-home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(home.join("user.npmrc"), "").unwrap();
        std::fs::write(home.join("global.npmrc"), "").unwrap();
        let launch_root = seed_matching_workspace_ancestor(&tmp.path().join("parent"));
        let adapter = local_adapter_package(tmp.path());

        let slots = AdapterSlots::new(2);
        let mut launched = Vec::new();
        let mut alive = Vec::new();
        for label in ["first", "second"] {
            let report = tmp.path().join(format!("adapter-report-{label}"));
            let mut cmd = AcpAdapterCommand::npx(npx.clone(), adapter.to_str().unwrap())
                .cwd(workspace.clone())
                .npx_launch_root(launch_root.clone())
                .env("ADAPTER_REPORT", report.as_os_str());
            for (k, v) in [
                ("HOME", home.clone()),
                ("npm_config_userconfig", home.join("user.npmrc")),
                ("npm_config_globalconfig", home.join("global.npmrc")),
                ("npm_config_cache", tmp.path().join("npm-cache")),
            ] {
                cmd = cmd.env(k, v.as_os_str());
            }
            for (k, v) in [
                ("npm_config_offline", "true"),
                ("npm_config_update_notifier", "false"),
                ("npm_config_loglevel", "error"),
                ("DD_TRACE_ENABLED", "false"),
            ] {
                cmd = cmd.env(k, v);
            }
            // The previous launch dir is still alive (`alive`), so npm now
            // sees two same-named sentinels under the matching glob.
            let mut spawned = spawn_adapter_in(&slots, &cmd, Duration::from_secs(5))
                .await
                .expect("spawn real npx");
            let deadline = tokio::time::Instant::now()
                + intentd_test_support::test_timeout(Duration::from_secs(120));
            let started = loop {
                if let Ok(s) = std::fs::read_to_string(&report) {
                    break s;
                }
                if let Ok(Some(status)) = spawned.child.try_wait() {
                    panic!(
                        "{label} launch: real npx exited {status:?} before the adapter started \
                         (254 = ancestor .npmrc script-shell adopted, 1 = duplicate workspace \
                         names); stderr: {:?}",
                        spawned.conn.recent_stderr()
                    );
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{label} launch: adapter never started"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            let cwd = PathBuf::from(
                started
                    .trim()
                    .strip_prefix("ADAPTER_STARTED ")
                    .unwrap_or_else(|| panic!("{label} launch: unexpected report {started:?}")),
            );
            assert!(
                cwd.starts_with(&launch_root),
                "{label} launch: adapter cwd {} is not under the launch root {}",
                cwd.display(),
                launch_root.display()
            );
            launched.push(cwd);
            alive.push(spawned);
        }
        assert_ne!(launched[0], launched[1], "each launch gets its own dir");
        for mut spawned in alive {
            spawned.child.reap().await;
        }
        for cwd in &launched {
            assert!(
                !cwd.exists(),
                "launch dir {} swept after reap",
                cwd.display()
            );
        }
    }

    /// Seed `root` as a VALID npm workspace root (`workspaces: ["packages/*"]`
    /// with a `packages/some-workspace` member) and return an npx launch root
    /// beneath it, outside the glob — where a daemon inheriting
    /// `npm_config_workspace=some-workspace` bootstrapped npx successfully
    /// before intent-hq/intent#5738.
    fn seed_valid_workspace_root(root: &Path) -> PathBuf {
        let member = root.join("packages").join("some-workspace");
        std::fs::create_dir_all(&member).unwrap();
        std::fs::write(
            root.join("package.json"),
            r#"{"name":"root","private":true,"workspaces":["packages/*"]}"#,
        )
        .unwrap();
        std::fs::write(
            member.join("package.json"),
            r#"{"name":"some-workspace","version":"1.0.0"}"#,
        )
        .unwrap();
        let launch_root = root.join(".intent").join("agent-configs");
        std::fs::create_dir_all(&launch_root).unwrap();
        launch_root
    }

    /// intent-hq/intent#5738 (regression of the `--workspaces=false` fix
    /// against the REAL npm CLI): an `npm_config_workspace` selector reaching
    /// the ephemeral npx bootstrap from the environment — in any letter case —
    /// is fatal next to `--workspaces=false` (`Cannot use --no-workspaces and
    /// --workspace at the same time`, exit 1). The launch must remove the
    /// selectors after every env merge (here they arrive as explicit command
    /// env, the last merge) while the unrelated npm settings this test relies
    /// on pass through. Offline; skips without `npx`.
    #[tokio::test]
    async fn real_npx_adapter_ignores_inherited_npm_workspace_selectors() {
        let Some(npx) = intent_providers::resolve_on_path("npx") else {
            eprintln!("skipping real-npx inherited selector regression: npx not on PATH");
            return;
        };
        let tmp = test_tempdir("intent-adapter-npx-real-selector-");
        let workspace = tmp.path().join("plain workspace");
        std::fs::create_dir(&workspace).unwrap();
        let home = tmp.path().join("clean-home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(home.join("user.npmrc"), "").unwrap();
        std::fs::write(home.join("global.npmrc"), "").unwrap();
        let launch_root = seed_valid_workspace_root(&tmp.path().join("valid-workspace"));
        let adapter = local_adapter_package(tmp.path());
        let report = tmp.path().join("adapter-report");

        let mut cmd = AcpAdapterCommand::npx(npx, adapter.to_str().unwrap())
            .cwd(workspace)
            .npx_launch_root(launch_root.clone())
            .env("ADAPTER_REPORT", report.as_os_str());
        for (k, v) in [
            ("HOME", home.clone()),
            ("npm_config_userconfig", home.join("user.npmrc")),
            ("npm_config_globalconfig", home.join("global.npmrc")),
            ("npm_config_cache", tmp.path().join("npm-cache")),
        ] {
            cmd = cmd.env(k, v.as_os_str());
        }
        for (k, v) in [
            ("npm_config_offline", "true"),
            ("npm_config_update_notifier", "false"),
            ("npm_config_loglevel", "error"),
            ("DD_TRACE_ENABLED", "false"),
            // The inherited selectors under test, in both spellings npm accepts.
            ("npm_config_workspace", "some-workspace"),
            ("NPM_CONFIG_WORKSPACE", "some-workspace"),
        ] {
            cmd = cmd.env(k, v);
        }

        let slots = AdapterSlots::new(1);
        let mut spawned = spawn_adapter_in(&slots, &cmd, Duration::from_secs(5))
            .await
            .expect("spawn real npx");
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(120));
        let started = loop {
            if let Ok(s) = std::fs::read_to_string(&report) {
                break s;
            }
            if let Ok(Some(status)) = spawned.child.try_wait() {
                panic!(
                    "real npx exited {status:?} before the adapter started (1 = `Cannot use \
                     --no-workspaces and --workspace at the same time`); stderr: {:?}",
                    spawned.conn.recent_stderr()
                );
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "adapter never started"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let cwd = PathBuf::from(
            started
                .trim()
                .strip_prefix("ADAPTER_STARTED ")
                .unwrap_or_else(|| panic!("unexpected report {started:?}")),
        );
        assert!(
            cwd.starts_with(&launch_root),
            "adapter cwd {} is not under the launch root {}",
            cwd.display(),
            launch_root.display()
        );
        spawned.child.reap().await;
    }

    /// Run the local package `bin` (body `bin_body`) through the REAL npm CLI
    /// as an ephemeral npx adapter, with the user npm settings `user_npm` and
    /// `NODE_OPTIONS=--max-old-space-size=4096`; assert the environment the
    /// adapter writes to `$ADAPTER_REPORT` (`env` from a shell it starts, or
    /// its own) holds exactly those npm settings — no other `npm_*`,
    /// `INIT_CWD` or `NODE` variable npm sets for its run — and none of
    /// Intent's npx variables, and return it. Offline, with private user/global npmrc and
    /// cache; `None` without `npx`.
    async fn real_npx_adapter_env(
        test: &str,
        bin_body: &str,
        user_npm: &[(&str, &str)],
    ) -> Option<BTreeMap<String, String>> {
        let Some(npx) = intent_providers::resolve_on_path("npx") else {
            eprintln!("skipping {test}: npx not on PATH");
            return None;
        };
        let tmp = test_tempdir("intent-adapter-npx-real-env-");
        let home = tmp.path().join("clean-home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(home.join("user.npmrc"), "").unwrap();
        std::fs::write(home.join("global.npmrc"), "").unwrap();
        let adapter = tmp.path().join("adapter");
        std::fs::create_dir_all(&adapter).unwrap();
        std::fs::write(
            adapter.join("package.json"),
            r#"{"name":"intentd-test-env-adapter","version":"1.0.0","bin":{"intentd-test-env-adapter":"cli"}}"#,
        )
        .unwrap();
        std::fs::write(adapter.join("cli"), bin_body).unwrap();
        let report = tmp.path().join("adapter-report");
        // A user tool named like the adapter's bin, first on the launch PATH:
        // npx must still run the pinned package's bin, never this one.
        let user_bin = tmp.path().join("user bin");
        std::fs::create_dir(&user_bin).unwrap();
        let decoy = user_bin.join("intentd-test-env-adapter");
        std::fs::write(&decoy, "#!/bin/sh\nexit 97\n").unwrap();
        std::fs::set_permissions(&decoy, std::fs::Permissions::from_mode(0o755)).unwrap();
        let launch_path = std::env::join_paths(
            std::iter::once(user_bin.clone())
                .chain(std::env::split_paths(&enhanced_path(Some(&npx)))),
        )
        .unwrap()
        .into_string()
        .unwrap();

        let mut cmd = AcpAdapterCommand::npx(npx, adapter.to_str().unwrap())
            .npx_launch_root(tmp.path().join("launch-root"))
            .env("PATH", launch_path.as_str())
            .env("ADAPTER_REPORT", report.as_os_str())
            .env("DD_TRACE_ENABLED", "false")
            .env("NODE_OPTIONS", "--max-old-space-size=4096")
            .env("HOME", home.as_os_str());
        let mut expected: BTreeMap<String, String> = [
            ("npm_config_userconfig", home.join("user.npmrc")),
            ("npm_config_globalconfig", home.join("global.npmrc")),
            ("npm_config_cache", tmp.path().join("npm-cache")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_string_lossy().into_owned()))
        .collect();
        for (k, v) in [
            ("npm_config_offline", "true"),
            ("npm_config_update_notifier", "false"),
            ("npm_config_loglevel", "error"),
        ]
        .into_iter()
        .chain(user_npm.iter().copied())
        {
            expected.insert(k.to_owned(), v.to_owned());
        }
        let is_npm_var = |key: &str| {
            key.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("npm_"))
                || key == "INIT_CWD"
                || key == "NODE"
        };
        for (key, _) in std::env::vars_os() {
            let key = key.to_string_lossy().into_owned();
            if is_npm_var(&key) && !expected.contains_key(&key) {
                cmd = cmd.env_remove(key);
            }
        }
        for (k, v) in &expected {
            cmd = cmd.env(k.clone(), v);
        }

        let slots = AdapterSlots::new(1);
        let mut spawned = spawn_adapter_in(&slots, &cmd, Duration::from_secs(5))
            .await
            .expect("spawn real npx");
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(120));
        let shell_env = loop {
            if let Ok(s) = std::fs::read_to_string(&report) {
                break s;
            }
            if let Ok(Some(status)) = spawned.child.try_wait() {
                panic!(
                    "real npx exited {status:?} before the adapter reported; stderr: {:?}",
                    spawned.conn.recent_stderr()
                );
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "adapter never reported"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        spawned.child.reap().await;
        let vars: BTreeMap<String, String> = shell_env
            .lines()
            .filter_map(|line| line.split_once('='))
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        let npm_vars: BTreeMap<String, String> = vars
            .iter()
            .filter(|(k, _)| is_npm_var(k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(
            npm_vars, expected,
            "the adapter's shells see exactly the launch's npm variables, none of npx's"
        );
        assert!(
            !vars.keys().any(|k| k.starts_with("INTENTD_NPX_")),
            "Intent's npx plumbing leaked: {vars:?}"
        );
        // npm puts the package's bin folders, a node_modules/.bin for every
        // ancestor of the launch dir and its node-gyp-bin ahead of PATH. The
        // shell sees the launch PATH first; only the package's own bin
        // folders (inside the npm cache) may follow it.
        let path = vars.get("PATH").map_or("", String::as_str);
        let rest = path.strip_prefix(launch_path.as_str()).unwrap_or_else(|| {
            panic!("PATH must start with the launch PATH {launch_path:?}, got {path:?}")
        });
        let cache = tmp.path().join("npm-cache");
        for dir in std::env::split_paths(rest).filter(|d| !d.as_os_str().is_empty()) {
            assert!(
                dir.starts_with(&cache),
                "only the npx package's bin folders may follow the launch PATH, got {}",
                dir.display()
            );
        }
        Some(vars)
    }

    /// intent-hq/intentd#3840 against the REAL npm CLI: npm exports its own
    /// settings (`npm_config_yes`, `npm_config_allow_scripts`, the npx project
    /// root, every CLI flag) into the package it runs. A shell the npx-run
    /// Node adapter starts must see exactly the npm settings the launch had —
    /// including the user's `ignore-scripts=true` that npx ran with
    /// `--ignore-scripts=false` — and the launch's `NODE_OPTIONS` without
    /// Intent's preload.
    #[tokio::test]
    async fn real_npx_adapter_keeps_npx_settings_out_of_its_shells() {
        let Some(vars) = real_npx_adapter_env(
            "real-npx settings scrub regression",
            "#!/usr/bin/env node\n\
             const fs = require('fs');\n\
             const out = require('child_process').execFileSync('sh', ['-c', 'env'], { encoding: 'utf8' });\n\
             fs.writeFileSync(process.env.ADAPTER_REPORT + '.tmp', out);\n\
             fs.renameSync(process.env.ADAPTER_REPORT + '.tmp', process.env.ADAPTER_REPORT);\n\
             process.stdin.resume();\n",
            &[("npm_config_ignore_scripts", "true")],
        )
        .await
        else {
            return;
        };
        assert_eq!(
            vars.get("NODE_OPTIONS").map(String::as_str),
            Some("--max-old-space-size=4096"),
            "NODE_OPTIONS comes back without the preload"
        );
    }

    /// The scrub cannot depend on the adapter being a Node program or on
    /// `NODE_OPTIONS` reaching it: a shell-script bin gets a clean
    /// environment too, and a user's npm `node-options` setting (which npm
    /// puts in the adapter's `NODE_OPTIONS` in place of the launch's) is
    /// honoured as npm intends.
    #[tokio::test]
    async fn real_npx_shell_adapter_with_npm_node_options_gets_no_npx_settings() {
        let Some(vars) = real_npx_adapter_env(
            "real-npx shell adapter settings scrub regression",
            "#!/bin/sh\n\
             env > \"$ADAPTER_REPORT.tmp\" && mv \"$ADAPTER_REPORT.tmp\" \"$ADAPTER_REPORT\"\n\
             exec cat > /dev/null\n",
            &[("npm_config_node_options", "--no-warnings")],
        )
        .await
        else {
            return;
        };
        assert_eq!(
            vars.get("NODE_OPTIONS").map(String::as_str),
            Some("--no-warnings"),
            "npm's node-options setting reaches the adapter, without the preload"
        );
    }

    /// Control: the selector scrub is npx-only — a resolved binary receives an
    /// explicit `npm_config_workspace` unchanged.
    #[tokio::test]
    async fn binary_adapter_keeps_npm_workspace_selectors() {
        let tmp = test_tempdir("intent-adapter-bin-selector-");
        let report = tmp.path().join("bin-report");
        let cmd = AcpAdapterCommand::binary(
            PathBuf::from("sh"),
            vec![
                "-c".into(),
                "printf '%s' \"$npm_config_workspace\" > \"$INTENTD_BIN_REPORT\"".into(),
            ],
        )
        .cwd(tmp.path().to_path_buf())
        .env("INTENTD_BIN_REPORT", report.as_os_str())
        .env("npm_config_workspace", "some-workspace");

        let slots = AdapterSlots::new(1);
        let mut adapter = spawn_adapter_in(&slots, &cmd, Duration::from_secs(5))
            .await
            .expect("spawn sh");
        assert!(adapter.child.wait().await.expect("wait sh").success());
        assert_eq!(
            std::fs::read_to_string(&report).expect("sh reported the selector"),
            "some-workspace"
        );
    }

    /// A fake `npx` that stays alive like a real adapter chain: records its
    /// cwd, starts a grandchild (`sleep`, its pid in
    /// `$INTENTD_FAKE_NPX_PIDFILE`) and waits on it. A `kill_on_drop` SIGKILL
    /// of the direct child alone leaves that grandchild running.
    const LIVE_FAKE_NPX_SCRIPT: &str = r#"#!/bin/sh
printf '%s\n' "$PWD" > "$INTENTD_FAKE_NPX_REPORT.tmp" && mv "$INTENTD_FAKE_NPX_REPORT.tmp" "$INTENTD_FAKE_NPX_REPORT"
sleep 300 &
echo $! > "$INTENTD_FAKE_NPX_PIDFILE"
wait
"#;

    /// SIGKILLs a pid on drop so a test failure never leaves the fixture's
    /// `sleep` grandchild behind.
    struct KillGrandchildOnDrop(i32);

    impl Drop for KillGrandchildOnDrop {
        fn drop(&mut self) {
            use nix::sys::signal::{kill, Signal};
            let _ = kill(nix::unistd::Pid::from_raw(self.0), Signal::SIGKILL);
        }
    }

    fn grandchild_alive(pid: i32) -> bool {
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
    }

    /// A fake `npx` whose leader EXITS right after starting its grandchild,
    /// leaving the `sleep` behind in the leader's process group (plain `sh`,
    /// no job control). Models an adapter chain whose direct child died
    /// while a same-group descendant kept running in the launch dir. The
    /// grandchild IGNORES SIGTERM (`SIG_IGN` survives `exec`), so only the
    /// group's SIGKILL escalation — which must not be skipped because the
    /// leader is already reaped — can end it.
    const EXITING_FAKE_NPX_SCRIPT: &str = r#"#!/bin/sh
printf '%s\n' "$PWD" > "$INTENTD_FAKE_NPX_REPORT.tmp" && mv "$INTENTD_FAKE_NPX_REPORT.tmp" "$INTENTD_FAKE_NPX_REPORT"
sh -c 'trap "" TERM; exec sleep 300' &
echo $! > "$INTENTD_FAKE_NPX_PIDFILE"
exit 0
"#;

    /// A fake `npx` whose grandchild ESCAPES into its own process group (job
    /// control, like `reap_child_sweeps_grandchild_in_foreign_process_group`)
    /// and whose leader reports SIGTERM by touching
    /// `$INTENTD_FAKE_NPX_TERMINATED` before exiting — the marker lets a test
    /// act at a known point inside the reap (after the snapshot and the
    /// group signal, before the sweep). The trap goes in before the pidfile
    /// write: the test may start the reap as soon as the pidfile exists.
    const ESCAPING_FAKE_NPX_SCRIPT: &str = r#"#!/bin/bash
printf '%s\n' "$PWD" > "$INTENTD_FAKE_NPX_REPORT.tmp" && mv "$INTENTD_FAKE_NPX_REPORT.tmp" "$INTENTD_FAKE_NPX_REPORT"
set -m
trap ': > "$INTENTD_FAKE_NPX_TERMINATED"; exit 0' TERM
sleep 300 &
echo $! > "$INTENTD_FAKE_NPX_PIDFILE"
wait
"#;

    /// Name of the SIGTERM marker file [`ESCAPING_FAKE_NPX_SCRIPT`] touches.
    const LEADER_TERMINATED_MARKER: &str = "leader-terminated";

    /// Spawn a fake npx `script` under `tmp` through the admitted spawn path.
    /// Returns the adapter, the launch dir the fake npx reported, and its
    /// grandchild's pid.
    async fn spawn_fake_npx(
        tmp: &Path,
        slots: &Arc<AdapterSlots>,
        script: &str,
    ) -> (SpawnedAdapter, PathBuf, i32) {
        use std::os::unix::fs::PermissionsExt;
        let report = tmp.join("npx-report");
        let pidfile = tmp.join("grandchild.pid");
        let npx = tmp.join("npx");
        std::fs::write(&npx, script).unwrap();
        std::fs::set_permissions(&npx, std::fs::Permissions::from_mode(0o755)).unwrap();
        let cmd = AcpAdapterCommand::npx(npx, "claude-agent-acp@0.0.0-test")
            .npx_launch_root(tmp.join("launch-root"))
            .env("INTENTD_FAKE_NPX_REPORT", report.as_os_str())
            .env("INTENTD_FAKE_NPX_PIDFILE", pidfile.as_os_str())
            .env(
                "INTENTD_FAKE_NPX_TERMINATED",
                tmp.join(LEADER_TERMINATED_MARKER).as_os_str(),
            );
        let adapter = spawn_adapter_in(slots, &cmd, Duration::from_secs(5))
            .await
            .expect("spawn fake npx");
        let (npx_cwd, _) = read_npx_report(&report).await;
        let mut grandchild = None;
        for _ in 0..250 {
            if let Ok(s) = tokio::fs::read_to_string(&pidfile).await {
                if let Ok(pid) = s.trim().parse::<i32>() {
                    grandchild = Some(pid);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (
            adapter,
            npx_cwd,
            grandchild.expect("grandchild pid written"),
        )
    }

    /// Hold `adapter` until the task is aborted (drops it un-reaped).
    async fn park_forever(adapter: SpawnedAdapter) {
        let _adapter = adapter;
        std::future::pending::<()>().await;
    }

    /// Reap `adapter` in a task a test can abort mid-way.
    async fn reap_adapter(mut adapter: SpawnedAdapter) {
        adapter.child.reap().await;
    }

    /// Spawn the live fake npx under `tmp`, in a task that then parks
    /// forever holding the adapter. Returns the parked task, the launch dir
    /// the fake npx reported, and its grandchild's pid.
    async fn spawn_parked_live_npx(
        tmp: &Path,
        slots: &Arc<AdapterSlots>,
    ) -> (tokio::task::JoinHandle<()>, PathBuf, i32) {
        let (adapter, npx_cwd, grandchild) = spawn_fake_npx(tmp, slots, LIVE_FAKE_NPX_SCRIPT).await;
        let parked = tokio::spawn(park_forever(adapter));
        (parked, npx_cwd, grandchild)
    }

    fn pgid_of(pid: i32) -> i32 {
        nix::unistd::getpgid(Some(nix::unistd::Pid::from_raw(pid)))
            .expect("pgid")
            .as_raw()
    }

    /// Poll until the grandchild is gone, then until the launch dir is
    /// removed and the slot returned; each bounded by `deadline`.
    async fn assert_tree_then_dir_and_slot_released(
        grandchild: i32,
        npx_cwd: &Path,
        slots: &AdapterSlots,
        deadline: tokio::time::Instant,
        what: &str,
    ) {
        while grandchild_alive(grandchild) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what}: grandchild {grandchild} still alive (launch dir exists = {}, free slots = {})",
                npx_cwd.exists(),
                slots.available()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        while npx_cwd.exists() || slots.available() != 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what}: after the tree died: launch dir exists = {}, free slots = {} (want none / 1)",
                npx_cwd.exists(),
                slots.available()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Exited-leader regression: `attribute_early_exit` (one-shot, probe)
    /// runs [`observe_exit_status`], which waits the direct child, so by the
    /// time [`AdapterChild::reap`] runs `Child::id()` is already `None`. The
    /// reap must still signal the spawn-time process group — a same-group
    /// descendant can outlive the leader in the launch dir — and only then
    /// remove the dir and return the slot.
    #[tokio::test]
    async fn reap_after_the_leader_exited_still_kills_its_group_before_removing_the_launch_dir() {
        let tmp = test_tempdir("intent-adapter-npx-exited-leader-");
        let slots = Arc::new(AdapterSlots::new(1));
        let (mut adapter, npx_cwd, grandchild) =
            spawn_fake_npx(tmp.path(), &slots, EXITING_FAKE_NPX_SCRIPT).await;
        let _sweep = KillGrandchildOnDrop(grandchild);
        let leader_pid = adapter.child.id().expect("leader pid").cast_signed();
        assert_eq!(
            pgid_of(grandchild),
            leader_pid,
            "grandchild must share the leader's process group for this regression"
        );

        let status = observe_exit_status(&mut adapter.child, &adapter.conn).await;
        assert!(
            status.is_some_and(|s| s.success()),
            "leader exited cleanly: {status:?}"
        );
        assert!(
            adapter.child.id().is_none(),
            "leader already waited: Child::id() must be None to exercise the regression"
        );
        assert!(
            grandchild_alive(grandchild),
            "grandchild outlives the leader"
        );
        assert!(npx_cwd.is_dir());
        assert_eq!(slots.available(), 0);

        adapter.child.reap().await;

        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(5));
        assert_tree_then_dir_and_slot_released(
            grandchild,
            &npx_cwd,
            &slots,
            deadline,
            "reap of an exited leader",
        )
        .await;
    }

    /// Mid-reap cancellation regression: the caller of [`AdapterChild::reap`]
    /// is cancelled after the reap has snapshotted descendants and signalled
    /// the leader but before the escaped-descendant sweep. The pre-kill
    /// snapshot is the only way to find an escaped descendant (post-kill it
    /// has reparented to init), so cancellation must not discard it: the
    /// escaped grandchild must still die, and only then the launch dir go
    /// and the slot return.
    ///
    /// A stalled runner can keep the leader's TERM trap from running within
    /// `TERM_GRACE`, so the SIGKILL wins and the reap finishes with no
    /// marker. Such an attempt never reached the cancellation point: its
    /// cleanup is still checked, and a fresh attempt is made.
    #[tokio::test]
    async fn cancelling_a_reap_midway_still_sweeps_the_escaped_descendant() {
        const ATTEMPTS: usize = 5;
        for attempt in 1..=ATTEMPTS {
            if cancel_reap_midway_attempt(attempt).await {
                return;
            }
        }
        panic!("leader never reported SIGTERM before the reap's SIGKILL in {ATTEMPTS} attempts");
    }

    /// One attempt of the mid-reap cancellation regression. Returns `false`
    /// when the reap finished before the leader reported SIGTERM (no
    /// cancellation point reached; the cleanup is still asserted).
    async fn cancel_reap_midway_attempt(attempt: usize) -> bool {
        let tmp = test_tempdir("intent-adapter-npx-cancel-reap-");
        let slots = Arc::new(AdapterSlots::new(1));
        let (adapter, npx_cwd, grandchild) =
            spawn_fake_npx(tmp.path(), &slots, ESCAPING_FAKE_NPX_SCRIPT).await;
        let _sweep = KillGrandchildOnDrop(grandchild);
        let leader_pid = adapter.child.id().expect("leader pid").cast_signed();
        assert_ne!(
            pgid_of(grandchild),
            leader_pid,
            "grandchild must be in a foreign process group for this regression"
        );
        let terminated = tmp.path().join(LEADER_TERMINATED_MARKER);
        assert!(!terminated.exists());

        let reaping = tokio::spawn(reap_adapter(adapter));
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(5));
        while !terminated.exists() {
            if reaping.is_finished() && !terminated.exists() {
                reaping.await.expect("reap task");
                let deadline = tokio::time::Instant::now()
                    + intentd_test_support::test_timeout(Duration::from_secs(10));
                assert_tree_then_dir_and_slot_released(
                    grandchild,
                    &npx_cwd,
                    &slots,
                    deadline,
                    &format!("attempt {attempt}: reap finished before the leader's TERM trap ran"),
                )
                .await;
                return false;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "attempt {attempt}: leader never reported SIGTERM and the reap is still running"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        reaping.abort();
        let outcome = reaping.await;
        assert!(
            outcome
                .as_ref()
                .map_or_else(tokio::task::JoinError::is_cancelled, |()| true),
            "reap task neither finished nor cancelled: {outcome:?}"
        );

        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(10));
        assert_tree_then_dir_and_slot_released(
            grandchild,
            &npx_cwd,
            &slots,
            deadline,
            &format!("reap cancelled mid-way (cancelled = {})", outcome.is_err()),
        )
        .await;
        true
    }

    /// Cancellation regression (intent-hq/intent#5738 follow-up): before the
    /// isolation the process cwd was a persistent workspace, so a cancelled
    /// run left nothing to remove. Now the cwd is the temporary launch dir,
    /// and dropping the adapter mid-run (task abort, timeout, early return)
    /// must not delete it ahead of the process tree: the direct child's
    /// `kill_on_drop` SIGKILL reaches neither the grandchild nor the escaped
    /// descendants, so the directory has to survive until the bounded reap
    /// (group kill + descendant sweep) has finished — and only then is it
    /// removed and the slot returned.
    #[tokio::test]
    async fn cancelled_npx_adapter_keeps_its_launch_dir_until_the_tree_is_reaped() {
        let tmp = test_tempdir("intent-adapter-npx-cancel-");
        let slots = Arc::new(AdapterSlots::new(1));
        let (parked, npx_cwd, grandchild) = spawn_parked_live_npx(tmp.path(), &slots).await;
        let _sweep = KillGrandchildOnDrop(grandchild);
        assert!(npx_cwd.is_dir());
        assert!(grandchild_alive(grandchild));
        assert_eq!(slots.available(), 0, "slot held while the adapter runs");

        parked.abort();
        assert!(parked.await.unwrap_err().is_cancelled());

        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(10));
        while grandchild_alive(grandchild) {
            assert!(
                npx_cwd.is_dir(),
                "launch dir {} removed while grandchild {grandchild} is still alive",
                npx_cwd.display()
            );
            assert!(
                tokio::time::Instant::now() < deadline,
                "grandchild {grandchild} still alive 10s after the adapter was dropped"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        while npx_cwd.exists() || slots.available() != 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "after the tree died: launch dir exists = {}, free slots = {} (want none / 1)",
                npx_cwd.exists(),
                slots.available()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// When the runtime shuts down while an adapter is still live, the
    /// bounded cleanup cannot run to completion; the launch dir must then be
    /// retained (a small orphan directory) rather than deleted from under a
    /// tree that may still be running.
    #[test]
    fn launch_dir_is_retained_when_the_runtime_shuts_down_before_cleanup_finishes() {
        let tmp = test_tempdir("intent-adapter-npx-shutdown-");
        let slots = Arc::new(AdapterSlots::new(1));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_parked, npx_cwd, grandchild) = rt.block_on(spawn_parked_live_npx(tmp.path(), &slots));
        let _sweep = KillGrandchildOnDrop(grandchild);
        assert!(npx_cwd.is_dir());

        drop(rt);
        assert!(
            npx_cwd.is_dir(),
            "launch dir {} deleted on runtime shutdown although its cleanup never finished",
            npx_cwd.display()
        );
    }
}
