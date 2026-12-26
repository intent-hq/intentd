//! Repo cache upkeep: once an hour, for each `<owner>/<repo>` slot of the repo
//! cache that new workspaces are copied from (copy-on-write when the
//! filesystem allows it):
//!
//! 1. A slot no live (non-archived) workspace uses is deleted.
//! 2. A slot whose `.intent/config.json` sets `cacheWarmScript` is replaced,
//!    every `workspace.repoCacheRefreshHours` (default 24, `0` = off), by a
//!    fresh clone in which that script ran (dependency downloads, a baseline
//!    build). Copy-on-write checkouts keep untracked files, so new
//!    workspaces start with the script's output. A failed script keeps the
//!    old slot.
//!
//! Only a regular daemon does this. An orchestrator (and the stateless
//! request replicas it runs) keeps workspace files on other machines and has
//! no copy-on-write checkouts, and a node-mode daemon has no workspaces of
//! its own.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime};

use intent_core::{GitRemoteUrl, RepoRef, WorkspaceListFilter, WorkspaceStatus};
use intent_git::repo_cache::upkeep::{self, CacheSlot, EvictOutcome};
use intent_services::feature_api::repo_config::read_repo_config;
use intent_services::feature_api::{write_private_script, Services};

use crate::{script_ops, setup_runner};

/// Time between upkeep passes.
const TICK: Duration = Duration::from_secs(3600);

/// Delay before the first pass, clear of the startup burst.
const START_DELAY: Duration = Duration::from_secs(300);

/// Longest a warm script may run before it is killed.
const WARM_SCRIPT_TIMEOUT: Duration = Duration::from_secs(3600);

/// A slot a cache ensure used this recently is never deleted: a
/// `workspace.create` (or `repo.warmCache` before one) is likely about to
/// copy it.
const EVICT_GRACE: Duration = Duration::from_secs(3600);

/// How much of a failed warm script's output its log line carries.
const OUTPUT_TAIL_BYTES: usize = 4096;

/// The repository config, relative to the repository root.
const REPO_CONFIG_PATH: &str = ".intent/config.json";

/// Set in the warm script's environment, so a script can tell a cache warm
/// from a workspace setup.
const WARM_ENV: &str = "INTENT_REPO_CACHE_WARM";

/// What one upkeep pass did, by `owner/repo`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct UpkeepReport {
    pub(crate) warmed: Vec<String>,
    pub(crate) warm_failed: Vec<String>,
    pub(crate) evicted: Vec<String>,
}

impl UpkeepReport {
    fn is_empty(&self) -> bool {
        self.warmed.is_empty() && self.warm_failed.is_empty() && self.evicted.is_empty()
    }
}

/// Repo cache upkeep, on [`Services`].
pub(crate) trait RepoCacheUpkeepExt {
    fn repo_cache_upkeep_allowed(&self) -> bool;
    async fn run_repo_cache_upkeep(&self, now: SystemTime) -> UpkeepReport;
    fn spawn_repo_cache_upkeep_loop(&self) -> tokio::task::JoinHandle<()>;
}

impl RepoCacheUpkeepExt for Services {
    /// Whether this daemon keeps a repo cache for copy-on-write checkouts.
    fn repo_cache_upkeep_allowed(&self) -> bool {
        !self.orchestrator_mode() && !self.workspace_homes() && !self.node_mode()
    }

    /// One pass over every slot (see the module docs). A store read error
    /// skips the pass, so no slot is ever deleted on a partial view.
    async fn run_repo_cache_upkeep(&self, now: SystemTime) -> UpkeepReport {
        let mut report = UpkeepReport::default();
        if !self.repo_cache_upkeep_allowed() {
            return report;
        }
        let root = match self.feature_repo_cache_root() {
            Ok(root) => root,
            Err(error) => {
                tracing::warn!(%error, "repo cache upkeep: no workspaces root");
                return report;
            }
        };
        let active = match live_repos(self).await {
            Ok(active) => active,
            Err(error) => {
                tracing::warn!(%error, "repo cache upkeep: workspace list failed; pass skipped");
                return report;
            }
        };
        let list_root = root.clone();
        let slots = tokio::task::spawn_blocking(move || upkeep::list_cache_slots(&list_root))
            .await
            .unwrap_or_default();
        let hours = self.effective_settings().workspace.repo_cache_refresh_hours;
        let interval = (hours > 0).then(|| Duration::from_secs(u64::from(hours) * 3600));
        for slot in slots {
            let name = format!("{}/{}", slot.owner, slot.repo);
            if !active.contains(&slot.identity()) {
                match upkeep::evict_cached_repo(&root, &slot, EVICT_GRACE).await {
                    Ok(EvictOutcome::Evicted) => report.evicted.push(name),
                    Ok(EvictOutcome::Busy | EvictOutcome::RecentlyUsed) => {}
                    Err(error) => {
                        tracing::warn!(repo = %name, %error, "repo cache upkeep: unused slot not deleted");
                    }
                }
                continue;
            }
            let Some(interval) = interval else {
                continue;
            };
            match warm_slot(self, &root, &slot, interval, now).await {
                WarmOutcome::Skipped => {}
                WarmOutcome::Warmed => report.warmed.push(name),
                WarmOutcome::Failed => report.warm_failed.push(name),
            }
        }
        report
    }

    /// Start the hourly upkeep loop: a finished no-op task where upkeep is
    /// not allowed. Stops when the settings task group closes; the
    /// composition root also aborts it on shutdown.
    fn spawn_repo_cache_upkeep_loop(&self) -> tokio::task::JoinHandle<()> {
        if !self.repo_cache_upkeep_allowed() {
            return intent_core::spawn_daemon(async {});
        }
        let services = self.clone();
        intent_core::spawn_daemon(async move {
            tokio::select! {
                biased;
                () = services.feature_settings_tasks().closed() => return,
                () = tokio::time::sleep(START_DELAY) => {}
            }
            if let Ok(root) = services.feature_repo_cache_root() {
                let _ = tokio::task::spawn_blocking(move || upkeep::remove_upkeep_leftovers(&root))
                    .await;
            }
            loop {
                let report = services.run_repo_cache_upkeep(SystemTime::now()).await;
                if !report.is_empty() {
                    tracing::info!(
                        warmed = ?report.warmed,
                        warm_failed = ?report.warm_failed,
                        evicted = ?report.evicted,
                        "repo cache upkeep pass complete"
                    );
                }
                tokio::select! {
                    biased;
                    () = services.feature_settings_tasks().closed() => break,
                    () = tokio::time::sleep(TICK) => {}
                }
            }
        })
    }
}

/// The repositories live workspaces use: the persisted GitHub owner/name, and
/// the `origin` of each local checkout (which covers GitLab and other
/// forges, keyed like the cache by the last two URL path segments). Remote
/// workspaces never copy this daemon's cache.
async fn live_repos(services: &Services) -> intent_core::Result<HashSet<RepoRef>> {
    let workspaces = services
        .store()
        .list_workspaces(WorkspaceListFilter::ACTIVE)
        .await?;
    let mut repos = HashSet::new();
    let mut checkouts = Vec::new();
    for ws in workspaces {
        if ws.archived || ws.is_retired() || ws.status == WorkspaceStatus::Deleted || ws.is_remote {
            continue;
        }
        if let (Some(owner), Some(name)) = (&ws.repository_owner, &ws.repository_name) {
            if !owner.is_empty() && !name.is_empty() {
                repos.insert(RepoRef::new(owner.as_str(), name.as_str()));
            }
        }
        if let Some(path) = ws.worktree_path.or(ws.repository_path) {
            checkouts.push(PathBuf::from(path));
        }
    }
    let from_origins = tokio::task::spawn_blocking(move || {
        checkouts
            .iter()
            .filter_map(|path| intent_git::remote::origin_url(path).ok().flatten())
            .filter_map(|url| GitRemoteUrl::parse(&url).and_then(|u| u.repo_slug()))
            .collect::<Vec<_>>()
    })
    .await
    .map_err(|e| intent_core::Error::Internal(format!("repo cache upkeep task failed: {e}")))?;
    repos.extend(from_origins);
    Ok(repos)
}

enum WarmOutcome {
    Skipped,
    Warmed,
    Failed,
}

/// Once the last check is at least `interval` old, read `cacheWarmScript`
/// from the tip of the repository's default branch (so a script added after
/// the cache was cloned is found), and when it is set, replace `slot` with a
/// fresh warmed clone. Every check is recorded, so a repository without a
/// script is fetched once per interval.
async fn warm_slot(
    services: &Services,
    root: &Path,
    slot: &CacheSlot,
    interval: Duration,
    now: SystemTime,
) -> WarmOutcome {
    let previous = upkeep::read_warm_state(root, &slot.owner, &slot.repo);
    if previous.is_some_and(|state| !state.is_older_than(interval, now)) {
        return WarmOutcome::Skipped;
    }
    let keep_output = previous.is_some_and(|state| state.holds_output);
    let name = format!("{}/{}", slot.owner, slot.repo);
    let fail = |reason: &str| {
        tracing::warn!(repo = %name, reason, "repo cache warm failed; the cached copy is unchanged");
        upkeep::write_warm_state(root, &slot.owner, &slot.repo, keep_output);
        WarmOutcome::Failed
    };
    let Some(url) = slot.origin_url() else {
        return fail("the cached copy has no origin remote");
    };
    let egress_policy = services.egress_policy();
    let token = services.feature_git_token_for_url(&url).await;
    let config = match upkeep::read_default_branch_file_with_egress(
        slot,
        REPO_CONFIG_PATH,
        token.as_deref(),
        &egress_policy,
    )
    .await
    {
        Ok(config) => config,
        Err(error) => {
            tracing::warn!(repo = %name, %error, "repo cache warm: fetch failed");
            return fail("fetch failed");
        }
    };
    // No script (or it was removed): the slot holds no warm output any
    // more, so the next refresh cleans ignored files again.
    if config.as_deref().and_then(warm_script_in).is_none() {
        upkeep::write_warm_state(root, &slot.owner, &slot.repo, false);
        return WarmOutcome::Skipped;
    }
    let staged = match upkeep::stage_fresh_clone_with_egress(
        root,
        &slot.owner,
        &slot.repo,
        &url,
        token.as_deref(),
        &egress_policy,
    )
    .await
    {
        Ok(staged) => staged,
        Err(error) => {
            tracing::warn!(repo = %name, %error, "repo cache warm: fresh clone failed");
            return fail("fresh clone failed");
        }
    };
    // The fresh clone's config wins: the default branch may have changed or
    // dropped the script since the cached copy was refreshed.
    let Some(script) = read_warm_script(staged.path()).await else {
        upkeep::write_warm_state(root, &slot.owner, &slot.repo, false);
        return WarmOutcome::Skipped;
    };
    tracing::info!(repo = %name, script_length = script.len(), "executing repo cache warm script");
    if !run_warm_script(&name, staged.path(), &script).await {
        return fail("warm script failed");
    }
    match upkeep::publish_staged_clone(staged).await {
        Ok(()) => {
            tracing::info!(repo = %name, "repo cache warmed");
            WarmOutcome::Warmed
        }
        Err(error) => {
            tracing::warn!(repo = %name, %error, "repo cache warm: swap failed");
            fail("swap failed")
        }
    }
}

/// The non-blank `cacheWarmScript` of a `.intent/config.json` text.
fn warm_script_in(config: &str) -> Option<String> {
    serde_json::from_str::<intent_core::RepoConfig>(config)
        .ok()?
        .cache_warm_script
        .filter(|script| !script.trim().is_empty())
}

/// The non-blank `cacheWarmScript` of the checkout at `path`.
async fn read_warm_script(path: &Path) -> Option<String> {
    read_repo_config(path)
        .await
        .cache_warm_script
        .filter(|script| !script.trim().is_empty())
}

/// Run `script` in `dir` with the setup script's shell, an enhanced `PATH`
/// and a [`WARM_SCRIPT_TIMEOUT`]. The script file and its output live in a
/// private temp folder outside `dir`, so they never become part of the
/// cached copy. Returns whether it exited with 0.
async fn run_warm_script(name: &str, dir: &Path, script: &str) -> bool {
    let scratch = match tempfile::Builder::new()
        .prefix("intent-cache-warm-")
        .tempdir()
    {
        Ok(scratch) => scratch,
        Err(error) => {
            tracing::warn!(repo = %name, %error, "repo cache warm script: no scratch folder");
            return false;
        }
    };
    let runner = setup_runner::select(
        cfg!(windows),
        if cfg!(windows) {
            setup_runner::find_windows_sh()
        } else {
            None
        },
    );
    let script_path = scratch
        .path()
        .join(format!("warm.{}", runner.script_extension()));
    let log_path = scratch.path().join("warm.log");
    if let Err(error) = write_private_script(&script_path, script).await {
        tracing::warn!(repo = %name, %error, "repo cache warm script: write failed");
        return false;
    }
    let (stdout, stderr) =
        match std::fs::File::create(&log_path).and_then(|file| Ok((file.try_clone()?, file))) {
            Ok(files) => files,
            Err(error) => {
                tracing::warn!(repo = %name, %error, "repo cache warm script: no output file");
                return false;
            }
        };
    let mut command = match &runner {
        setup_runner::SetupScriptRunner::PosixSh { sh, .. } => {
            let mut command = tokio::process::Command::new(sh);
            command.arg(script_path.to_string_lossy().replace('\\', "/"));
            command
        }
        setup_runner::SetupScriptRunner::CmdWrapper => {
            // workload-spawn: allow — the Windows branch of the one warm spawn; the helper below covers both
            let mut command = tokio::process::Command::new("cmd.exe");
            command.args(["/d", "/c"]).arg(&script_path);
            command
        }
    };
    command
        .current_dir(dir)
        .env(WARM_ENV, "1")
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .kill_on_drop(true);
    if let Some(path) = tokio::task::spawn_blocking(script_ops::enhanced_shell_path)
        .await
        .ok()
        .flatten()
    {
        command.env("PATH", path);
    }
    #[cfg(unix)]
    command.process_group(0);
    intent_core::workload::Workload::new(
        intent_core::workload::WorkloadKind::CacheWarm,
        format!("cache warm script for {name}"),
    )
    .apply_pinned(&mut command);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            tracing::warn!(repo = %name, %error, "repo cache warm script: spawn failed");
            return false;
        }
    };
    // Kills the whole group when the run ends, and when this future is
    // dropped mid-run (the daemon stops): `kill_on_drop` alone reaches only
    // the shell, and a leftover build would keep writing to the clone the
    // caller swaps in or deletes.
    let _group = ProcessGroupGuard(child.id());
    let (succeeded, exit_code) = match tokio::time::timeout(WARM_SCRIPT_TIMEOUT, child.wait()).await
    {
        Ok(Ok(status)) => (status.success(), status.code()),
        Ok(Err(error)) => {
            tracing::warn!(repo = %name, %error, "repo cache warm script: wait failed");
            (false, None)
        }
        Err(_) => {
            kill_process_group(child.id());
            let _ = child.kill().await;
            tracing::warn!(repo = %name, "repo cache warm script timed out");
            (false, None)
        }
    };
    if !succeeded {
        let bytes = tokio::fs::read(&log_path).await.unwrap_or_default();
        let start = bytes.len().saturating_sub(OUTPUT_TAIL_BYTES);
        let output = String::from_utf8_lossy(&bytes[start..]).trim().to_string();
        tracing::warn!(repo = %name, exit_code = ?exit_code, output = %output, "repo cache warm script failed");
    }
    succeeded
}

/// Kills the warm script's process tree on drop (SIGKILL to its process
/// group on Unix, `taskkill /T` on Windows). Declared after the `Child`, so
/// it runs while the child handle is still open.
struct ProcessGroupGuard(Option<u32>);

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        kill_process_group(self.0);
    }
}

#[cfg(unix)]
fn kill_process_group(pid: Option<u32>) {
    if let Some(pid) = pid.and_then(|pid| i32::try_from(pid).ok()) {
        let _ = nix::sys::signal::killpg(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
}

/// Windows has no process groups: end the script's process tree with
/// `taskkill /T`. Called while the `Child` (and so its process handle) is
/// still alive, so the pid cannot name another process.
#[cfg(windows)]
fn kill_process_group(pid: Option<u32>) {
    if let Some(pid) = pid {
        // workload-spawn: allow — taskkill ends the warm script's own process tree; it runs no repository code
        let _ = std::process::Command::new("taskkill")
            .args(["/T", "/F", "/PID", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

#[cfg(not(any(unix, windows)))]
fn kill_process_group(_pid: Option<u32>) {}

#[cfg(all(test, unix))]
mod tests;
