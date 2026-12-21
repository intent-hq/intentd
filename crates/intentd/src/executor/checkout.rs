//! Where a remote agent works on the node: an isolated git worktree of the
//! commit head recorded as the agent's `base` ref, fetched from head over
//! the link's git connection, and the WIP pushes that send the agent's work
//! back under its own refs.

use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context as _;

use intent_core::node_link::{
    forge_agent_branch, forge_home_branch, ForgeFetchModule, ForgeLaunch, HomeRef, SubmodulePin,
    WarmCommand,
};
use intent_core::{AgentId, BoxFuture, HomeId, WorkspaceId};
use intent_git::node_git::{self, AgentRemote, CheckoutCache, ForgeSeed, ModuleCheckout};

use super::storage::{HomePurgeRecreated, IdlePurgeMarker, ProviderSession, Storage};

/// Longest a WIP push may take; a lost git connection fails it sooner.
pub(super) const WIP_PUSH_TIMEOUT: Duration = Duration::from_secs(120);

/// Longest a final stop's push may take (nodeProtocol 9).
pub(super) const FINAL_PUSH_TIMEOUT: Duration = Duration::from_secs(60);

/// Longest a plain stop's exit push (including lock wait) may take so it
/// cannot stall `StopAck` past head's stop-wait budget.
pub(super) const PLAIN_EXIT_PUSH_TIMEOUT: Duration = Duration::from_secs(20);

/// An agent's prepared working directory.
#[derive(Debug)]
pub(super) struct Prepared {
    pub(super) worktree: PathBuf,
    /// The agent's private temp folder beside the worktree, removed with it.
    pub(super) tmp: PathBuf,
    /// For the agent's first turn: each saved `wip` that could not be
    /// restored on top of its saved head ([`first_turn_notice`]).
    pub(super) unrestored: Vec<String>,
    /// This launch created the checkout (it did not keep one).
    pub(super) fresh: bool,
    /// This checkout was recreated after automatic idle cleanup purged it.
    pub(super) idle_purged: bool,
}

/// What one push of a home checkout sent (nodeProtocol 19).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HomePush {
    pub(super) head: String,
    pub(super) wip: String,
    /// The previous `home/head` tip this push replaced without
    /// fast-forwarding (an amend, rebase or reset).
    pub(super) rewritten: Option<String>,
}

/// What a new checkout gets before its setup ([`Checkouts::prepare`]).
#[derive(Clone, Copy, Default)]
pub(super) struct FreshCheckout<'a> {
    /// The GitHub repositories its caches are seeded from, with the
    /// machine's forge token.
    pub(super) seed: Option<(&'a ForgeSeed, Option<&'a str>)>,
    /// Copy the repository's warm template output into it.
    pub(super) warm: bool,
}

/// How the runner gets an agent's working directory and sends its work back.
pub(super) trait Checkouts: Send + Sync {
    /// The agent's working directory at `base_commit`, with `submodules`
    /// (nodeProtocol 10) checked out at their pins. A relaunched agent
    /// (same id) keeps the checkout it already has, with its work; one whose
    /// checkout was removed starts from its saved `head` ref with its saved
    /// `wip` changes restored on top, in every repository. A new checkout
    /// with `seed` first fetches from GitHub what its caches lack, with the
    /// machine's forge token, so head sends only the rest. A new checkout
    /// with `warm` gets the ignored build output of the repository's warm
    /// template, when the machine has one.
    fn prepare<'a>(
        &'a self,
        agent_id: &'a AgentId,
        workspace_id: &'a WorkspaceId,
        base: (&'a str, &'a str),
        submodules: &'a [SubmodulePin],
        fresh: FreshCheckout<'a>,
        progress: &'a (dyn Fn(&str) + Send + Sync),
    ) -> BoxFuture<'a, anyhow::Result<Prepared>>;

    /// Build a new warm template of `repo_key` with `warm` (node-link
    /// "Warm checkouts") at `base` and `submodules`, when one is due and
    /// this machine can copy on write into `agent_id`'s checkouts folder.
    /// One build per repository at a time is the caller's.
    fn warm_build<'a>(
        &'a self,
        _agent_id: &'a AgentId,
        (_base, _repo_key): (&'a str, &'a str),
        _submodules: &'a [SubmodulePin],
        _warm: &'a WarmCommand,
        _pty: Arc<intent_pty::PtyHost>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    /// The machine-local directory a setup script gets as `MAIN_CHECKOUT`
    /// for the repository `repo_key`, created empty.
    fn main_checkout(&self, repo_key: &str) -> anyhow::Result<PathBuf>;

    /// Who holds the checkout caches' lock and who waits for it, for the
    /// runner's waits; `None` without caches.
    fn lock_status(&self) -> Option<node_git::LockStatus> {
        None
    }

    /// The agent's existing checkout on this machine, if it has one (it
    /// stays after the agent's process stops). Saved scripts run in it.
    fn existing(&self, agent_id: &AgentId) -> Option<PathBuf>;

    /// Where the agent's own checkout is, or will be once prepared.
    fn worktree(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf>;

    /// Remove the agent's own checkout and keep the rest of its directory,
    /// so the next [`Self::prepare`] makes a fresh one.
    fn discard_checkout<'a>(&'a self, agent_id: &'a AgentId) -> BoxFuture<'a, ()>;

    /// Push the agent's committed `HEAD` to its `head` ref and a commit of
    /// its dirty tree to its `wip` ref, within `timeout`; its pinned
    /// submodules first, deepest first.
    fn push_wip<'a>(
        &'a self,
        agent_id: &'a AgentId,
        workspace_id: &'a WorkspaceId,
        worktree: &'a Path,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<()>>;

    /// The agent's private temp folder, created on demand in its own
    /// directory: also for an agent that works in another agent's checkout
    /// (nodeProtocol 13), so two agents never share one.
    fn agent_tmp(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf>;

    /// The agents with a directory here.
    fn agents(&self) -> Vec<AgentId>;

    /// The provider session the agent last ran with here, if recorded.
    fn provider_session(&self, agent_id: &AgentId) -> Option<ProviderSession>;

    /// Record the provider session the agent runs with now.
    fn record_provider_session(
        &self,
        agent_id: &AgentId,
        session: &ProviderSession,
    ) -> anyhow::Result<()>;

    /// Remove the agent's directory and its worktree's registration in the
    /// caches; removing an agent with none is a no-op.
    fn remove<'a>(&'a self, agent_id: &'a AgentId) -> BoxFuture<'a, anyhow::Result<()>>;

    /// Record the workspace an agent belongs to (for safety pushes on idle cleanup).
    fn record_agent_workspace(&self, _agent_id: &AgentId, _workspace_id: &WorkspaceId) {}

    /// The workspace recorded for `agent_id`, if any.
    fn agent_workspace(&self, _agent_id: &AgentId) -> Option<WorkspaceId> {
        None
    }

    /// Update `agent_id`'s last-used activity timestamp.
    fn touch_agent(&self, _agent_id: &AgentId, _now: std::time::SystemTime) {}

    /// Latest known activity timestamp for `agent_id`.
    fn agent_last_used(&self, _agent_id: &AgentId) -> Option<std::time::SystemTime> {
        None
    }

    /// Whether `agent_id` has prior persisted history on this runner.
    fn has_agent_record(&self, _agent_id: &AgentId) -> bool {
        false
    }

    /// Whether `agent_id` has an active `idle-purged` marker.
    #[cfg(test)]
    fn has_agent_idle_purge(&self, _agent_id: &AgentId) -> bool {
        false
    }

    /// Clear `agent_id`'s `idle-purged` marker after recreation.
    fn clear_agent_idle_purge(&self, _agent_id: &AgentId) {}

    /// Purge `agent_id`'s idle checkout directory while keeping its record and
    /// writing an `idle-purged` marker, then prune git caches. Returns whether
    /// a checkout was actually removed.
    fn purge_idle_agent<'a>(
        &'a self,
        _agent_id: &'a AgentId,
        _purged_at: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(async { Ok(false) })
    }

    /// Give the agent's own checkout `worktree` its agent-local branch and
    /// worktree-scoped `origin` for `forge` (nodeProtocol 15), or remove
    /// them for a launch without one.
    fn forge<'a>(
        &'a self,
        agent_id: &'a AgentId,
        worktree: &'a Path,
        forge: Option<&'a ForgeLaunch>,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        let _ = (agent_id, worktree, forge);
        Box::pin(async { Ok(()) })
    }

    /// Give the home checkout `worktree` of `home` its branch and
    /// `origin` for a top-level agent's `forge` (nodeProtocol 23); whether
    /// the checkout is on that branch.
    fn forge_home<'a>(
        &'a self,
        home: &'a HomeRef,
        worktree: &'a Path,
        forge: &'a ForgeLaunch,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        let _ = (home, worktree, forge);
        Box::pin(async { Ok(true) })
    }

    /// Give `worktree` an `origin` at `remote_url` when it has none, for a
    /// sub-agent that fetches GitHub through the backend (nodeProtocol 17).
    fn forge_origin<'a>(
        &'a self,
        worktree: &'a Path,
        remote_url: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        let _ = (worktree, remote_url);
        Box::pin(async { Ok(()) })
    }

    /// Give the submodule `module` of `checkout` its `origin` when it is
    /// populated there, is no symlink, and is that module's repository;
    /// whether it has one now (set, or kept).
    fn forge_module_origin<'a>(
        &'a self,
        checkout: &'a Path,
        repo_key: &'a str,
        module: &'a ForgeFetchModule,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        let _ = (checkout, repo_key, module);
        Box::pin(async { Ok(false) })
    }

    /// The checkout of the workspace home `home` (nodeProtocol 19), made
    /// from the workspace's `home/head` with `home/wip` restored on top,
    /// with `submodules` at their pins; an existing one is kept as it is
    /// (`fresh: false`).
    fn prepare_home<'a>(
        &'a self,
        home: &'a HomeRef,
        repo_key: &'a str,
        submodules: &'a [SubmodulePin],
        progress: &'a (dyn Fn(&str) + Send + Sync),
    ) -> BoxFuture<'a, anyhow::Result<Prepared>>;

    /// The home's checkout on this machine, if it has one.
    fn existing_home(&self, home_id: &HomeId) -> Option<PathBuf>;

    /// The homes with a directory here, with their workspace.
    fn homes(&self) -> Vec<(HomeId, Option<WorkspaceId>)>;

    /// Push the home checkout's `HEAD` to `home/head` and a commit of its
    /// dirty tree to `home/wip`, within `timeout`. `previous` is the
    /// `home/head` this machine pushed last, for [`HomePush::rewritten`].
    fn push_home<'a>(
        &'a self,
        home: &'a HomeRef,
        worktree: &'a Path,
        previous: Option<&'a str>,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<HomePush>>;

    /// A moved home's one last push (node-link.md "Home final stop"): the
    /// checkout's `HEAD` and a commit of its dirty tree to
    /// `home/orphaned/<orphaned_at>/{head,wip}`, within `timeout`. The same
    /// checkout pushes the same commits again, so a retry lands.
    fn push_home_orphaned<'a>(
        &'a self,
        home: &'a HomeRef,
        worktree: &'a Path,
        orphaned_at: &'a str,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<HomePush>>;

    /// The commit `worktree`'s `HEAD` is at, for the backup watcher.
    fn head_commit<'a>(&'a self, worktree: &'a Path) -> BoxFuture<'a, Option<String>>;

    /// Remove the home's directory and its worktree's registration in the
    /// caches; removing a home with none is a no-op.
    fn remove_home<'a>(&'a self, home_id: &'a HomeId) -> BoxFuture<'a, anyhow::Result<()>>;

    /// Update `home_id`'s last-used activity timestamp.
    fn touch_home(&self, _home_id: &HomeId, _now: std::time::SystemTime) {}

    /// Latest known activity timestamp for `home_id`.
    fn home_last_used(&self, _home_id: &HomeId) -> Option<std::time::SystemTime> {
        None
    }

    /// Read `home_id`'s `idle-purged` marker, if present.
    fn read_home_idle_purge(&self, _home_id: &HomeId) -> Option<IdlePurgeMarker> {
        None
    }

    /// Clear `home_id`'s `idle-purged` marker once recreated.
    fn clear_home_idle_purge(&self, _home_id: &HomeId) {}

    /// Record that `home_id` was recreated after an idle purge.
    fn record_home_recreated_from_purge(&self, _home_id: &HomeId, _info: &HomePurgeRecreated) {}

    /// Read the latest purge-recreation event for `home_id`.
    fn home_recreated_from_purge(&self, _home_id: &HomeId) -> Option<HomePurgeRecreated> {
        None
    }

    /// The last home `purge_id` that `agent_id` has been notified about.
    fn agent_seen_home_purge(&self, _agent_id: &AgentId) -> Option<String> {
        None
    }

    /// Record that `agent_id` has been notified about home `purge_id`.
    fn mark_agent_seen_home_purge(&self, _agent_id: &AgentId, _purge_id: &str) {}

    /// Purge `home_id`'s idle checkout directory while keeping its record and
    /// writing an `idle-purged` marker, then prune git caches. Returns whether
    /// a checkout was actually removed.
    fn purge_idle_home<'a>(
        &'a self,
        _home_id: &'a HomeId,
        _purged_at: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(async { Ok(false) })
    }

    /// Test seam: runs as the bind sweep is about to remove a checkout.
    #[cfg(test)]
    fn before_sweep_removal<'a>(&'a self, agent_id: &'a AgentId) -> BoxFuture<'a, ()> {
        let _ = agent_id;
        Box::pin(async {})
    }

    /// Test seam: runs during `purge_idle_homes` after removing the home from
    /// `homes.open` and before deleting the checkout on disk.
    #[cfg(test)]
    fn before_home_idle_purge<'a>(&'a self, home_id: &'a HomeId) -> BoxFuture<'a, ()> {
        let _ = home_id;
        Box::pin(async {})
    }

    /// Test seam: runs during `purge_idle_agents` while holding `state.sweeping`
    /// and before deleting the checkout on disk.
    #[cfg(test)]
    fn before_agent_idle_purge<'a>(&'a self, agent_id: &'a AgentId) -> BoxFuture<'a, ()> {
        let _ = agent_id;
        Box::pin(async {})
    }
}

/// Worktrees in the node's per-repository bare caches.
pub(super) struct GitCheckouts {
    cache: CheckoutCache,
    storage: Arc<Storage>,
}

impl GitCheckouts {
    pub(super) fn new(cache: CheckoutCache, storage: Arc<Storage>) -> Self {
        Self { cache, storage }
    }

    /// Give the new checkout `worktree` the warm template's ignored build
    /// output. Without a template, or when the disk cannot copy on write,
    /// setup runs without it.
    async fn copy_warm(
        &self,
        repo_key: &str,
        worktree: &Path,
        submodules: &[SubmodulePin],
        progress: &(dyn Fn(&str) + Send + Sync),
    ) {
        let Some(checkouts) = worktree.parent() else {
            return;
        };
        if !self.cache.warm_supported(checkouts) {
            return;
        }
        let started = Instant::now();
        match self.cache.warm_copy(repo_key, worktree, submodules).await {
            Ok(Some(copied)) if copied.dirs > 0 => progress(&format!(
                "Copied the warm build output in {}s",
                started.elapsed().as_secs()
            )),
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%error, "node: could not copy the warm build output");
                progress("Could not copy the warm build output; setup runs without it");
            }
        }
    }
}

impl Checkouts for GitCheckouts {
    fn lock_status(&self) -> Option<node_git::LockStatus> {
        Some(self.cache.lock_status())
    }

    fn provider_session(&self, agent_id: &AgentId) -> Option<ProviderSession> {
        self.storage.provider_session(agent_id)
    }

    fn record_provider_session(
        &self,
        agent_id: &AgentId,
        session: &ProviderSession,
    ) -> anyhow::Result<()> {
        self.storage.record_provider_session(agent_id, session)
    }

    fn main_checkout(&self, repo_key: &str) -> anyhow::Result<PathBuf> {
        self.storage.main_checkout(repo_key)
    }

    fn existing(&self, agent_id: &AgentId) -> Option<PathBuf> {
        let worktree = self.storage.existing_worktree(agent_id)?;
        worktree.join(".git").exists().then_some(worktree)
    }

    fn worktree(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf> {
        self.storage.agent_worktree(agent_id)
    }

    fn discard_checkout<'a>(&'a self, agent_id: &'a AgentId) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if let Some(worktree) = self.storage.existing_worktree(agent_id) {
                self.discard(&worktree).await;
            }
        })
    }

    fn prepare<'a>(
        &'a self,
        agent_id: &'a AgentId,
        workspace_id: &'a WorkspaceId,
        (base_commit, repo_key): (&'a str, &'a str),
        submodules: &'a [SubmodulePin],
        FreshCheckout { seed, warm }: FreshCheckout<'a>,
        progress: &'a (dyn Fn(&str) + Send + Sync),
    ) -> BoxFuture<'a, anyhow::Result<Prepared>> {
        Box::pin(async move {
            node_git::validate_pins(submodules).context("the launch's submodule pins")?;
            let worktree = self.storage.agent_worktree(agent_id)?;
            let remote = AgentRemote::new(&workspace_id.0, &agent_id.0)?;
            let mut fresh = !worktree.join(".git").exists();
            if !fresh
                && read_base(&base_file(&worktree)).is_some_and(|recorded| recorded != base_commit)
            {
                self.discard(&worktree).await;
                fresh = true;
            }
            let mut notices = Vec::new();
            if fresh {
                if let Some((seed, token)) = seed {
                    let started = Instant::now();
                    let forge = seed.forge_name();
                    let seeded = self
                        .cache
                        .seed(repo_key, base_commit, submodules, seed, token, &|| {
                            progress(&format!("Fetching from {forge}…"));
                        })
                        .await;
                    if seeded.fetched > 0 {
                        progress(&format!(
                            "Fetched from {forge} in {}s",
                            started.elapsed().as_secs()
                        ));
                    }
                    if seeded.failed > 0 {
                        progress(&format!(
                            "Could not fetch from {forge}; fetching it from the backend"
                        ));
                    }
                }
                progress("Fetching the checkout…");
                let started = Instant::now();
                let checkout = self
                    .cache
                    .checkout(repo_key, &remote, &worktree)
                    .await
                    .context("fetch the agent's refs from head")?;
                progress(&format!(
                    "Fetched {} from the backend in {}s",
                    size(checkout.fetched_bytes),
                    started.elapsed().as_secs()
                ));
                if checkout.base != base_commit {
                    self.discard(&worktree).await;
                    anyhow::bail!(
                        "head's base ref is at {}, not the launched commit {base_commit}",
                        checkout.base
                    );
                }
                notices.extend(
                    checkout
                        .unrestored_wip
                        .map(|wip| unrestored_wip(&remote, &checkout.at, &wip)),
                );
            }
            // Recorded before the modules, so a push or removal of a
            // partly prepared checkout knows them.
            write_pins(&pins_file(&worktree), submodules)?;
            if fresh || read_base(&base_file(&worktree)).is_none() {
                write_base(&base_file(&worktree), base_commit)?;
            }
            // A kept checkout gets the pins it lacks (one prepared before
            // the machine knew them); its present modules are left alone.
            let modules = match self
                .cache
                .checkout_modules_reporting(repo_key, &remote, &worktree, submodules, &|path| {
                    // A kept checkout's output is its setup's: only a fresh
                    // one reports progress, which starts the output over.
                    if fresh {
                        progress(&format!("Fetching {path}…"));
                    }
                })
                .await
            {
                Ok(modules) => modules,
                Err(error) => {
                    if fresh {
                        self.discard(&worktree).await;
                    }
                    return Err(anyhow::anyhow!("{error}").context("check out the submodules"));
                }
            };
            notices.extend(modules.iter().filter_map(|module| {
                let ModuleCheckout {
                    path,
                    at,
                    unrestored_wip,
                    ..
                } = module;
                let wip = unrestored_wip.as_ref()?;
                Some(unrestored_module(&remote, path, at, wip))
            }));
            if fresh && warm {
                self.copy_warm(repo_key, &worktree, submodules, progress)
                    .await;
            }
            let idle_purged = self.storage.has_agent_idle_purge(agent_id);
            Ok(Prepared {
                tmp: self.storage.agent_tmp(agent_id)?,
                worktree,
                unrestored: notices,
                fresh,
                idle_purged,
            })
        })
    }

    fn warm_build<'a>(
        &'a self,
        agent_id: &'a AgentId,
        (base, repo_key): (&'a str, &'a str),
        submodules: &'a [SubmodulePin],
        warm: &'a WarmCommand,
        pty: Arc<intent_pty::PtyHost>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if !self
                .cache
                .warm_build_due(repo_key, &warm.script, warm.refresh_hours)
            {
                return;
            }
            let Ok(worktree) = self.storage.agent_worktree(agent_id) else {
                return;
            };
            let Some(checkouts) = worktree.parent() else {
                return;
            };
            if !self.cache.warm_supported(checkouts) {
                return;
            }
            let started = Instant::now();
            let built = self
                .cache
                .warm_build(repo_key, base, submodules, &warm.script, async |dir| {
                    super::setup::run_warm(&pty, dir, &warm.script).await
                })
                .await;
            match built {
                Ok(true) => {
                    tracing::info!(
                        repo_key,
                        secs = started.elapsed().as_secs(),
                        "node: built a warm template"
                    );
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(repo_key, %error, "node: could not build a warm template");
                }
            }
        })
    }

    fn push_wip<'a>(
        &'a self,
        agent_id: &'a AgentId,
        workspace_id: &'a WorkspaceId,
        worktree: &'a Path,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let remote = AgentRemote::new(&workspace_id.0, &agent_id.0)?;
            let pins = read_pins(&pins_file(worktree));
            tokio::time::timeout(
                timeout,
                self.cache.git().push_work_excluding(
                    worktree,
                    &remote,
                    &pins,
                    Some(&super::setup::excludes_dir(worktree)),
                ),
            )
            .await
            .context("WIP push timed out")??;
            Ok(())
        })
    }

    fn agent_tmp(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf> {
        self.storage.agent_tmp(agent_id)
    }

    fn agents(&self) -> Vec<AgentId> {
        self.storage.agent_ids()
    }

    fn remove<'a>(&'a self, agent_id: &'a AgentId) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            self.storage.remove_agent(agent_id)?;
            // The worktree's registration in its cache now points nowhere.
            let pruned = self.cache.prune().await;
            // Also after a failed prune: the branch is the agent's alone.
            self.cache
                .delete_branch(&forge_agent_branch(agent_id))
                .await;
            pruned.map_err(|e| anyhow::anyhow!("prune the checkout caches: {e}"))
        })
    }

    fn record_agent_workspace(&self, agent_id: &AgentId, workspace_id: &WorkspaceId) {
        if let Err(error) = self.storage.record_agent_workspace(agent_id, workspace_id) {
            tracing::debug!(agent = %agent_id, %error, "node: could not record agent workspace");
        }
    }

    fn agent_workspace(&self, agent_id: &AgentId) -> Option<WorkspaceId> {
        self.storage.agent_workspace(agent_id)
    }

    fn touch_agent(&self, agent_id: &AgentId, now: std::time::SystemTime) {
        if let Err(error) = self.storage.touch_agent(agent_id, now) {
            tracing::debug!(agent = %agent_id, %error, "node: could not update agent last-used");
        }
    }

    fn agent_last_used(&self, agent_id: &AgentId) -> Option<std::time::SystemTime> {
        self.storage.agent_last_used(agent_id)
    }

    fn has_agent_record(&self, agent_id: &AgentId) -> bool {
        self.storage.has_agent_record(agent_id)
    }

    #[cfg(test)]
    fn has_agent_idle_purge(&self, agent_id: &AgentId) -> bool {
        self.storage.has_agent_idle_purge(agent_id)
    }

    fn clear_agent_idle_purge(&self, agent_id: &AgentId) {
        self.storage.clear_agent_idle_purge(agent_id);
    }

    fn purge_idle_agent<'a>(
        &'a self,
        agent_id: &'a AgentId,
        purged_at: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(async move {
            let purged = self.storage.purge_idle_agent(agent_id, purged_at)?;
            if purged {
                let pruned = self.cache.prune().await;
                self.cache
                    .delete_branch(&forge_agent_branch(agent_id))
                    .await;
                pruned.map_err(|e| anyhow::anyhow!("prune the checkout caches: {e}"))?;
            }
            Ok(purged)
        })
    }

    fn forge<'a>(
        &'a self,
        agent_id: &'a AgentId,
        worktree: &'a Path,
        forge: Option<&'a ForgeLaunch>,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let local = forge_agent_branch(agent_id);
            if let Some(forge) = forge {
                return self
                    .cache
                    .set_forge(worktree, &local, &forge.remote_url, &forge.branch)
                    .await
                    .map_err(|e| anyhow::anyhow!("set up the agent's branch and origin: {e}"));
            }
            self.cache.clear_forge(worktree, &local).await;
            Ok(())
        })
    }

    fn forge_home<'a>(
        &'a self,
        home: &'a HomeRef,
        worktree: &'a Path,
        forge: &'a ForgeLaunch,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(async move {
            self.cache
                .set_home_forge(
                    worktree,
                    &forge_home_branch(&home.home_id),
                    &forge.remote_url,
                    &forge.branch,
                )
                .await
                .map_err(|e| anyhow::anyhow!("set up the home's branch and origin: {e}"))
        })
    }

    fn forge_origin<'a>(
        &'a self,
        worktree: &'a Path,
        remote_url: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            self.cache
                .ensure_origin(worktree, remote_url)
                .await
                .map_err(|e| anyhow::anyhow!("set up the sub-agent's origin: {e}"))
        })
    }

    fn forge_module_origin<'a>(
        &'a self,
        checkout: &'a Path,
        repo_key: &'a str,
        module: &'a ForgeFetchModule,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(async move {
            self.cache
                .ensure_module_origin(
                    checkout,
                    repo_key,
                    &module.path,
                    &module.module_key,
                    &module.remote_url,
                )
                .await
                .map_err(|e| anyhow::anyhow!("set up the submodule's origin: {e}"))
        })
    }

    fn prepare_home<'a>(
        &'a self,
        home: &'a HomeRef,
        repo_key: &'a str,
        submodules: &'a [SubmodulePin],
        progress: &'a (dyn Fn(&str) + Send + Sync),
    ) -> BoxFuture<'a, anyhow::Result<Prepared>> {
        Box::pin(async move {
            node_git::validate_pins(submodules).context("the home's submodule pins")?;
            let (dir, worktree, fresh) = self.home_paths(home)?;
            let remote = AgentRemote::home(&home.workspace_id.0, &home.home_id.0)?;
            let mut notices = Vec::new();
            if fresh {
                progress("Fetching the checkout…");
                let checkout = self
                    .cache
                    .checkout(repo_key, &remote, &worktree)
                    .await
                    .context("fetch the home's refs from head")?;
                notices.extend(
                    checkout
                        .unrestored_wip
                        .map(|wip| unrestored_wip(&remote, &checkout.at, &wip)),
                );
                write_pins(&pins_file(&worktree), submodules)?;
                let modules = self
                    .cache
                    .checkout_modules_reporting(repo_key, &remote, &worktree, submodules, &|path| {
                        progress(&format!("Fetching {path}…"));
                    })
                    .await;
                if let Err(error) = modules {
                    self.discard(&worktree).await;
                    return Err(anyhow::anyhow!("{error}").context("check out the submodules"));
                }
            }
            let tmp = dir.join("tmp");
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&tmp)
                .context("create the home's temp folder")?;
            let idle_purged = fresh && self.storage.read_home_idle_purge(&home.home_id).is_some();
            Ok(Prepared {
                worktree,
                tmp,
                unrestored: notices,
                fresh,
                idle_purged,
            })
        })
    }

    fn existing_home(&self, home_id: &HomeId) -> Option<PathBuf> {
        let worktree = self.storage.existing_home_worktree(home_id)?;
        worktree.join(".git").exists().then_some(worktree)
    }

    fn homes(&self) -> Vec<(HomeId, Option<WorkspaceId>)> {
        self.storage.home_ids()
    }

    fn push_home<'a>(
        &'a self,
        home: &'a HomeRef,
        worktree: &'a Path,
        previous: Option<&'a str>,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<HomePush>> {
        Box::pin(async move {
            let remote = AgentRemote::home(&home.workspace_id.0, &home.home_id.0)?;
            let pins = read_pins(&pins_file(worktree));
            let pushed = tokio::time::timeout(
                timeout,
                self.cache.git().push_work_excluding(
                    worktree,
                    &remote,
                    &pins,
                    Some(&super::setup::excludes_dir(worktree)),
                ),
            )
            .await
            .context("home push timed out")??;
            let rewritten = match previous {
                Some(old)
                    if old != pushed.head && !is_ancestor(worktree, old, &pushed.head).await =>
                {
                    Some(old.to_owned())
                }
                _ => None,
            };
            Ok(HomePush {
                head: pushed.head,
                wip: pushed.wip,
                rewritten,
            })
        })
    }

    fn push_home_orphaned<'a>(
        &'a self,
        home: &'a HomeRef,
        worktree: &'a Path,
        orphaned_at: &'a str,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<HomePush>> {
        Box::pin(async move {
            let remote =
                AgentRemote::home(&home.workspace_id.0, &home.home_id.0)?.orphaned(orphaned_at)?;
            let pins = read_pins(&pins_file(worktree));
            let pushed = tokio::time::timeout(
                timeout,
                self.cache.git().push_work_excluding(
                    worktree,
                    &remote,
                    &pins,
                    Some(&super::setup::excludes_dir(worktree)),
                ),
            )
            .await
            .context("the orphaned home push timed out")??;
            Ok(HomePush {
                head: pushed.head,
                wip: pushed.wip,
                rewritten: None,
            })
        })
    }

    fn head_commit<'a>(&'a self, worktree: &'a Path) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move {
            let mut cmd = tokio::process::Command::new("git");
            intent_git::apply_enhanced_git_path_tokio(&mut cmd);
            let output = cmd
                .arg("-C")
                .arg(worktree)
                .args(["rev-parse", "--verify", "--quiet", "HEAD^{commit}"])
                .env("GIT_TERMINAL_PROMPT", "0")
                .kill_on_drop(true)
                .output()
                .await
                .ok()?;
            output
                .status
                .success()
                .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
                .filter(|commit| !commit.is_empty())
        })
    }

    fn remove_home<'a>(&'a self, home_id: &'a HomeId) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            self.storage.remove_home(home_id)?;
            let pruned = self.cache.prune().await;
            // Also after a failed prune: the branch is the home's alone.
            self.cache.delete_branch(&forge_home_branch(home_id)).await;
            pruned.map_err(|e| anyhow::anyhow!("prune the checkout caches: {e}"))
        })
    }

    fn touch_home(&self, home_id: &HomeId, now: std::time::SystemTime) {
        if let Err(error) = self.storage.touch_home(home_id, now) {
            tracing::debug!(home = %home_id, %error, "node: could not update home last-used");
        }
    }

    fn home_last_used(&self, home_id: &HomeId) -> Option<std::time::SystemTime> {
        self.storage.home_last_used(home_id)
    }

    fn read_home_idle_purge(&self, home_id: &HomeId) -> Option<IdlePurgeMarker> {
        self.storage.read_home_idle_purge(home_id)
    }

    fn clear_home_idle_purge(&self, home_id: &HomeId) {
        self.storage.clear_home_idle_purge(home_id);
    }

    fn record_home_recreated_from_purge(&self, home_id: &HomeId, info: &HomePurgeRecreated) {
        if let Err(error) = self.storage.record_home_recreated_from_purge(home_id, info) {
            tracing::debug!(home = %home_id, %error, "node: could not record home purge recreation");
        }
    }

    fn home_recreated_from_purge(&self, home_id: &HomeId) -> Option<HomePurgeRecreated> {
        self.storage.home_recreated_from_purge(home_id)
    }

    fn agent_seen_home_purge(&self, agent_id: &AgentId) -> Option<String> {
        self.storage.agent_seen_home_purge(agent_id)
    }

    fn mark_agent_seen_home_purge(&self, agent_id: &AgentId, purge_id: &str) {
        if let Err(error) = self.storage.mark_agent_seen_home_purge(agent_id, purge_id) {
            tracing::debug!(agent = %agent_id, %error, "node: could not record seen home purge");
        }
    }

    fn purge_idle_home<'a>(
        &'a self,
        home_id: &'a HomeId,
        purged_at: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(async move {
            let purged = self.storage.purge_idle_home(home_id, purged_at)?;
            if purged {
                let pruned = self.cache.prune().await;
                self.cache.delete_branch(&forge_home_branch(home_id)).await;
                pruned.map_err(|e| anyhow::anyhow!("prune the checkout caches: {e}"))?;
            }
            Ok(purged)
        })
    }
}

/// Whether `old` is in `new`'s history in `worktree`'s repository. An
/// unknown commit (pruned, or never fetched) counts as not.
async fn is_ancestor(worktree: &Path, old: &str, new: &str) -> bool {
    let mut cmd = tokio::process::Command::new("git");
    intent_git::apply_enhanced_git_path_tokio(&mut cmd);
    cmd.arg("-C")
        .arg(worktree)
        .args(["merge-base", "--is-ancestor", old, new])
        .env("GIT_TERMINAL_PROMPT", "0")
        .kill_on_drop(true)
        .status()
        .await
        .is_ok_and(|status| status.success())
}

impl GitCheckouts {
    /// The home's directory, its checkout, and whether the checkout must
    /// still be made.
    fn home_paths(&self, home: &HomeRef) -> anyhow::Result<(PathBuf, PathBuf, bool)> {
        let dir = self.storage.home_dir(&home.workspace_id, &home.home_id)?;
        let worktree = dir.join("work");
        let fresh = !worktree.join(".git").exists();
        Ok((dir, worktree, fresh))
    }

    /// Remove a checkout this launch created and could not finish, so the
    /// next launch starts fresh.
    async fn discard(&self, worktree: &Path) {
        if let Err(error) = std::fs::remove_dir_all(worktree) {
            tracing::warn!(%error, "node: could not remove a partial checkout");
        }
        let _ = std::fs::remove_file(pins_file(worktree));
        let _ = std::fs::remove_file(base_file(worktree));
        let _ = std::fs::remove_dir_all(super::setup::excludes_dir(worktree));
        if let Err(error) = self.cache.prune().await {
            tracing::warn!(%error, "node: could not prune the checkout caches");
        }
    }
}

/// `bytes` for a progress line.
fn size(bytes: u64) -> String {
    const MIB: u64 = 1 << 20;
    if bytes < MIB {
        format!("{} KiB", bytes.div_ceil(1024))
    } else {
        let tenths = bytes * 10 / MIB;
        format!("{}.{} MiB", tenths / 10, tenths % 10)
    }
}

/// Where an agent's submodule pins are kept: beside its worktree, in its
/// own storage directory, so neither a push nor the agent sees them.
fn pins_file(worktree: &Path) -> PathBuf {
    worktree.with_file_name("submodules.json")
}

/// The `base_commit` this checkout was prepared from: beside `submodules.json`
/// in the agent's storage directory, so a relaunch against a revived workspace
/// with a new base commit discards the stale checkout instead of reusing it.
fn base_file(worktree: &Path) -> PathBuf {
    worktree.with_file_name("base-commit")
}

fn write_base(file: &Path, base_commit: &str) -> anyhow::Result<()> {
    let scratch = file.with_extension("tmp");
    std::fs::write(&scratch, base_commit).context("write the base commit")?;
    std::fs::rename(&scratch, file).context("write the base commit")
}

fn read_base(file: &Path) -> Option<String> {
    let value = std::fs::read_to_string(file).ok()?;
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn write_pins(file: &Path, pins: &[SubmodulePin]) -> anyhow::Result<()> {
    let body = serde_json::to_vec(pins).context("encode the submodule pins")?;
    let scratch = file.with_extension("json.tmp");
    std::fs::write(&scratch, body).context("write the submodule pins")?;
    std::fs::rename(&scratch, file).context("write the submodule pins")
}

/// The pins recorded with the checkout at `worktree`: its owner's, for an
/// agent that shares it.
pub(super) fn recorded_pins(worktree: &Path) -> Vec<SubmodulePin> {
    read_pins(&pins_file(worktree))
}

/// The agent's recorded pins; none for a checkout prepared without them.
fn read_pins(file: &Path) -> Vec<SubmodulePin> {
    match std::fs::read(file) {
        Ok(body) => serde_json::from_slice(&body).unwrap_or_else(|error| {
            tracing::warn!(%error, "node: unreadable submodule pins; pushing the superproject only");
            Vec::new()
        }),
        Err(_) => Vec::new(),
    }
}

const NOTE: &str = "Note from Intent: ";

/// What the agent's first turn is told about its checkout, as one notice:
/// that it runs on `new_machine` (head says its last run was on another
/// machine), that the machine resumed from its disk (`resumed_from_disk`),
/// that its checkout on this machine was automatically purged after being idle
/// and recreated (`workspace_purged`), and each saved `wip` that could not be
/// restored (`unrestored`, from [`Prepared::unrestored`]). `setup` is whether
/// a setup script ran for the checkout. `None` when there is nothing to tell.
pub(super) fn first_turn_notice(
    new_machine: Option<&str>,
    resumed_from_disk: bool,
    workspace_purged: bool,
    unrestored: &[String],
    setup: bool,
) -> Option<String> {
    let mut parts = Vec::new();
    if resumed_from_disk && new_machine.is_none() {
        parts.push(
            "This machine was stopped and started again from its disk. Your checkout, its \
             uncommitted changes and your home folder were kept. Running processes, terminals \
             and scripts stopped: start again the ones you still need. Software installed \
             outside your home folder may be gone."
                .to_owned(),
        );
    }
    if workspace_purged && new_machine.is_none() {
        let restored = if unrestored.is_empty() {
            "Your saved work (commits and uncommitted changes from your last push) was restored."
        } else {
            "Your saved commits were restored, but not all of your uncommitted changes (see below)."
        };
        let redo = if setup {
            "The workspace setup script ran again here; redo only any extra setup you did yourself."
        } else {
            "Re-run any setup you need."
        };
        parts.push(format!(
            "Your workspace checkout on this machine was automatically purged after being idle \
             and has been recreated. {restored} Local caches, build artifacts, temp files, \
             running processes, and untracked files outside git were cleared. {redo}"
        ));
    }
    if let Some(machine) = new_machine {
        let restored = if unrestored.is_empty() {
            "Your conversation and your saved work (commits and uncommitted changes from your \
             last push) were restored."
        } else {
            "Your conversation and your saved commits were restored, but not all of your \
             uncommitted changes (see below)."
        };
        let redo = if setup {
            "The workspace setup script ran again here; redo only the setup you did yourself."
        } else {
            "Re-run any setup you need."
        };
        parts.push(format!(
            "You're on a new machine ({machine}). {restored} Anything else from your previous \
             machine is gone: installed tools, caches, running processes, and files outside \
             your checkout. {redo}"
        ));
    }
    parts.extend(unrestored.iter().cloned());
    (!parts.is_empty()).then(|| format!("{NOTE}{}", parts.join("\n\n")))
}

/// [`unrestored_wip`] for the submodule at `path`, whose wip is pinned in
/// that submodule's repository.
fn unrestored_module(remote: &AgentRemote, path: &str, at: &str, wip: &str) -> String {
    let pinned = remote.unapplied_ref(wip);
    format!(
        "The submodule {path} of your checkout was recreated at its saved head commit {at}. \
         Its uncommitted work (commit {wip}) could not be applied on top of it and is kept in \
         {pinned} in that submodule's repository. Inspect it with \
         `git -C {path} diff {wip}^ {wip}` and reapply what you need."
    )
}

/// What the agent's first turn is told when its saved `wip` work could not
/// be restored on top of its saved head (the work is pinned on head).
fn unrestored_wip(remote: &AgentRemote, at: &str, wip: &str) -> String {
    let pinned = remote.unapplied_ref(wip);
    format!(
        "Your checkout was recreated at its saved head commit {at}. Its uncommitted work \
         (commit {wip}) could not be applied on top of it and is kept in {pinned}. Inspect it \
         with `git diff {wip}^ {wip}` in your checkout and reapply what you need."
    )
}

/// Test checkouts: a plain working directory per agent, and a record of the
/// WIP pushes the runner asked for.
#[cfg(test)]
pub(super) struct PlainCheckouts {
    storage: Arc<Storage>,
    pub(super) pushes: std::sync::Mutex<Vec<AgentId>>,
    /// The timeout of each push, in order.
    pub(super) push_timeouts: std::sync::Mutex<Vec<Duration>>,
    /// Fail every push, like a head that refuses it.
    pub(super) fail_pushes: std::sync::atomic::AtomicBool,
    /// Fail every removal.
    pub(super) fail_removals: std::sync::atomic::AtomicBool,
    /// Fail every checkout, like a base head cannot serve.
    pub(super) fail: std::sync::atomic::AtomicBool,
    /// Panic in the next push (after any hold), like a bug in the cleanup.
    pub(super) panic_push: std::sync::atomic::AtomicBool,
    /// Holds the next push: signals the first sender when it starts and
    /// waits for the receiver.
    pub(super) hold_push: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Fail every checkout as an unapplied wip that head would not pin.
    pub(super) fail_pin: std::sync::atomic::AtomicBool,
    /// The notice the next checkout reports.
    pub(super) notice: std::sync::Mutex<Option<String>>,
    /// The submodule pins of each checkout prepared, in order.
    pub(super) prepared_pins: std::sync::Mutex<Vec<Vec<SubmodulePin>>>,
    /// Every push waits here first, so a test can hold pushes until a
    /// number of them are under way together.
    pub(super) push_gate: Option<Arc<tokio::sync::Barrier>>,
    /// Holds the next sweep removal: signals the first sender when it
    /// starts and waits for the receiver.
    pub(super) hold_sweep: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// The home checkouts prepared, in order.
    pub(super) prepared_homes: std::sync::Mutex<Vec<HomeId>>,
    /// Holds the next checkout once its directory exists: signals the
    /// first sender and waits for the receiver.
    pub(super) hold_prepare: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Holds the next checkout removal before it removes anything, like
    /// a cache prune waiting behind another agent's fetch.
    pub(super) hold_discard: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Holds the next idle home purge between removing from `homes.open` and
    /// deleting the checkout on disk.
    pub(super) hold_home_purge: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Holds the next idle agent purge while holding `state.sweeping` and
    /// before deleting the checkout on disk.
    pub(super) hold_agent_purge: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    /// Every home checkout of the named home pauses here first, like a
    /// fetch from head that stalls.
    pub(super) hold_prepare_home:
        std::sync::Mutex<Option<(HomeId, Arc<intentd_test_support::PausePoint>)>>,
}

/// Beside the test home directories (so it outlives a removed checkout):
/// one line `<homeId> <target> <head>` per push of a home, `target` being
/// `home` or a moved home's `orphaned/<orphanedAt>`.
#[cfg(test)]
pub(super) const TEST_HOME_PUSH_LOG: &str = "home-pushes";

#[cfg(test)]
fn log_test_push(worktree: &Path, home: &HomeRef, target: &str, head: &str) -> anyhow::Result<()> {
    use std::io::Write as _;
    let homes = worktree
        .parent()
        .and_then(Path::parent)
        .context("a home checkout has a homes directory")?;
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(homes.join(TEST_HOME_PUSH_LOG))?;
    writeln!(log, "{} {target} {head}", home.home_id)?;
    Ok(())
}

/// In a test home checkout: the commit its `HEAD` is at, which a test
/// rewrites to stand for a commit.
#[cfg(test)]
pub(super) const TEST_HOME_HEAD: &str = ".test-head";

/// Beside a test home checkout: one `+` per checkout made there.
#[cfg(test)]
pub(super) const TEST_HOME_MADE: &str = "made";

/// Beside a test home checkout: one `+` per push of it.
#[cfg(test)]
pub(super) const TEST_HOME_PUSHED: &str = "pushed";

/// Beside a test home checkout: while it exists, every push of the home
/// fails, like a head that refuses it.
#[cfg(test)]
pub(super) const TEST_HOME_PUSH_FAILS: &str = "push-fails";

#[cfg(test)]
impl PlainCheckouts {
    pub(super) fn new(storage: Arc<Storage>) -> Arc<Self> {
        Arc::new(Self {
            storage,
            pushes: std::sync::Mutex::default(),
            push_timeouts: std::sync::Mutex::default(),
            fail_pushes: std::sync::atomic::AtomicBool::new(false),
            fail_removals: std::sync::atomic::AtomicBool::new(false),
            fail: std::sync::atomic::AtomicBool::new(false),
            fail_pin: std::sync::atomic::AtomicBool::new(false),
            hold_push: std::sync::Mutex::default(),
            panic_push: std::sync::atomic::AtomicBool::new(false),
            notice: std::sync::Mutex::default(),
            prepared_pins: std::sync::Mutex::default(),
            push_gate: None,
            hold_sweep: std::sync::Mutex::default(),
            prepared_homes: std::sync::Mutex::default(),
            hold_prepare: std::sync::Mutex::default(),
            hold_discard: std::sync::Mutex::default(),
            hold_home_purge: std::sync::Mutex::default(),
            hold_agent_purge: std::sync::Mutex::default(),
            hold_prepare_home: std::sync::Mutex::default(),
        })
    }

    /// Checkouts whose every push first waits at `gate`.
    pub(super) fn with_push_gate(
        storage: Arc<Storage>,
        gate: Arc<tokio::sync::Barrier>,
    ) -> Arc<Self> {
        let mut checkouts = Arc::into_inner(Self::new(storage)).expect("just created");
        checkouts.push_gate = Some(gate);
        Arc::new(checkouts)
    }
}

#[cfg(test)]
impl Checkouts for PlainCheckouts {
    fn provider_session(&self, agent_id: &AgentId) -> Option<ProviderSession> {
        self.storage.provider_session(agent_id)
    }

    fn record_provider_session(
        &self,
        agent_id: &AgentId,
        session: &ProviderSession,
    ) -> anyhow::Result<()> {
        self.storage.record_provider_session(agent_id, session)
    }

    fn main_checkout(&self, repo_key: &str) -> anyhow::Result<PathBuf> {
        self.storage.main_checkout(repo_key)
    }

    fn existing(&self, agent_id: &AgentId) -> Option<PathBuf> {
        self.storage.existing_agent_dir(agent_id)
    }

    fn worktree(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf> {
        self.storage.agent_worktree(agent_id)
    }

    fn discard_checkout<'a>(&'a self, agent_id: &'a AgentId) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let hold = self.hold_discard.lock().unwrap().take();
            if let Some((reached, release)) = hold {
                let _ = reached.send(());
                let _ = release.await;
            }
            if let Some(worktree) = self.storage.existing_agent_dir(agent_id) {
                let _ = std::fs::remove_dir_all(worktree);
            }
        })
    }

    fn prepare<'a>(
        &'a self,
        agent_id: &'a AgentId,
        _workspace_id: &'a WorkspaceId,
        _base: (&'a str, &'a str),
        submodules: &'a [SubmodulePin],
        _fresh: FreshCheckout<'a>,
        progress: &'a (dyn Fn(&str) + Send + Sync),
    ) -> BoxFuture<'a, anyhow::Result<Prepared>> {
        Box::pin(async move {
            for pin in submodules {
                progress(&format!("Fetching {}…", pin.path));
            }
            anyhow::ensure!(
                !self.fail.load(std::sync::atomic::Ordering::SeqCst),
                "head refused the fetch"
            );
            self.prepared_pins.lock().unwrap().push(submodules.to_vec());
            if self.fail_pin.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(anyhow::anyhow!("pin the unapplied wip on head: refused")
                    .context("fetch the agent's refs from head"));
            }
            let fresh = self.storage.existing_agent_dir(agent_id).is_none();
            let idle_purged = self.storage.has_agent_idle_purge(agent_id);
            let worktree = self.storage.agent_dir(agent_id)?;
            let hold = self.hold_prepare.lock().unwrap().take();
            if let Some((reached, release)) = hold {
                let _ = reached.send(());
                let _ = release.await;
            }
            Ok(Prepared {
                worktree,
                tmp: self.storage.agent_tmp(agent_id)?,
                unrestored: self.notice.lock().unwrap().take().into_iter().collect(),
                fresh,
                idle_purged,
            })
        })
    }

    fn push_wip<'a>(
        &'a self,
        agent_id: &'a AgentId,
        _workspace_id: &'a WorkspaceId,
        _worktree: &'a Path,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            self.pushes.lock().unwrap().push(agent_id.clone());
            self.push_timeouts.lock().unwrap().push(timeout);
            let hold = self.hold_push.lock().unwrap().take();
            if let Some((entered, release)) = hold {
                let _ = entered.send(());
                let _ = release.await;
            }
            assert!(
                !self
                    .panic_push
                    .swap(false, std::sync::atomic::Ordering::SeqCst),
                "test: the push panicked"
            );
            if let Some(gate) = &self.push_gate {
                gate.wait().await;
            }
            anyhow::ensure!(
                !self.fail_pushes.load(std::sync::atomic::Ordering::SeqCst),
                "head refused the push"
            );
            Ok(())
        })
    }

    fn agent_tmp(&self, agent_id: &AgentId) -> anyhow::Result<PathBuf> {
        self.storage.agent_tmp(agent_id)
    }

    fn agents(&self) -> Vec<AgentId> {
        self.storage.agent_ids()
    }

    fn remove<'a>(&'a self, agent_id: &'a AgentId) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            anyhow::ensure!(
                !self.fail_removals.load(std::sync::atomic::Ordering::SeqCst),
                "the checkout could not be removed"
            );
            self.storage.remove_agent(agent_id)
        })
    }

    fn record_agent_workspace(&self, agent_id: &AgentId, workspace_id: &WorkspaceId) {
        let _ = self.storage.record_agent_workspace(agent_id, workspace_id);
    }

    fn agent_workspace(&self, agent_id: &AgentId) -> Option<WorkspaceId> {
        self.storage.agent_workspace(agent_id)
    }

    fn touch_agent(&self, agent_id: &AgentId, now: std::time::SystemTime) {
        let _ = self.storage.touch_agent(agent_id, now);
    }

    fn agent_last_used(&self, agent_id: &AgentId) -> Option<std::time::SystemTime> {
        self.storage.agent_last_used(agent_id)
    }

    fn has_agent_record(&self, agent_id: &AgentId) -> bool {
        self.storage.has_agent_record(agent_id)
    }

    #[cfg(test)]
    fn has_agent_idle_purge(&self, agent_id: &AgentId) -> bool {
        self.storage.has_agent_idle_purge(agent_id)
    }

    fn clear_agent_idle_purge(&self, agent_id: &AgentId) {
        self.storage.clear_agent_idle_purge(agent_id);
    }

    fn purge_idle_agent<'a>(
        &'a self,
        agent_id: &'a AgentId,
        purged_at: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(async move {
            anyhow::ensure!(
                !self.fail_removals.load(std::sync::atomic::Ordering::SeqCst),
                "the checkout could not be removed"
            );
            self.storage.purge_idle_agent(agent_id, purged_at)
        })
    }

    fn before_sweep_removal<'a>(&'a self, _agent_id: &'a AgentId) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let hold = self.hold_sweep.lock().unwrap().take();
            if let Some((entered, release)) = hold {
                let _ = entered.send(());
                let _ = release.await;
            }
        })
    }

    fn before_home_idle_purge<'a>(&'a self, _home_id: &'a HomeId) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let hold = self.hold_home_purge.lock().unwrap().take();
            if let Some((entered, release)) = hold {
                let _ = entered.send(());
                let _ = release.await;
            }
        })
    }

    fn before_agent_idle_purge<'a>(&'a self, _agent_id: &'a AgentId) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let hold = self.hold_agent_purge.lock().unwrap().take();
            if let Some((entered, release)) = hold {
                let _ = entered.send(());
                let _ = release.await;
            }
        })
    }

    fn prepare_home<'a>(
        &'a self,
        home: &'a HomeRef,
        _repo_key: &'a str,
        submodules: &'a [SubmodulePin],
        progress: &'a (dyn Fn(&str) + Send + Sync),
    ) -> BoxFuture<'a, anyhow::Result<Prepared>> {
        Box::pin(async move {
            let pause = self
                .hold_prepare_home
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(held, _)| held == &home.home_id)
                .map(|(_, pause)| pause.clone());
            if let Some(pause) = pause {
                pause.pause().await;
            }
            for pin in submodules {
                progress(&format!("Fetching {}…", pin.path));
            }
            anyhow::ensure!(
                !self.fail.load(std::sync::atomic::Ordering::SeqCst),
                "head refused the fetch"
            );
            self.prepared_homes
                .lock()
                .unwrap()
                .push(home.home_id.clone());
            let dir = self.storage.home_dir(&home.workspace_id, &home.home_id)?;
            let worktree = dir.join("work");
            let fresh = !worktree.exists();
            let idle_purged = fresh && self.storage.read_home_idle_purge(&home.home_id).is_some();
            std::fs::create_dir_all(&worktree)?;
            if fresh {
                std::fs::write(worktree.join(TEST_HOME_HEAD), "0".repeat(40))?;
                let made = dir.join(TEST_HOME_MADE);
                let count = std::fs::read_to_string(&made).unwrap_or_default();
                std::fs::write(made, format!("{count}+"))?;
            }
            let tmp = dir.join("tmp");
            std::fs::create_dir_all(&tmp)?;
            Ok(Prepared {
                worktree,
                tmp,
                unrestored: Vec::new(),
                fresh,
                idle_purged,
            })
        })
    }

    fn existing_home(&self, home_id: &HomeId) -> Option<PathBuf> {
        self.storage
            .existing_home_worktree(home_id)
            .filter(|dir| dir.is_dir())
    }

    fn homes(&self) -> Vec<(HomeId, Option<WorkspaceId>)> {
        self.storage.home_ids()
    }

    fn push_home<'a>(
        &'a self,
        home: &'a HomeRef,
        worktree: &'a Path,
        _previous: Option<&'a str>,
        _timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<HomePush>> {
        Box::pin(async move {
            anyhow::ensure!(
                !self.fail_pushes.load(std::sync::atomic::Ordering::SeqCst),
                "head refused the push"
            );
            let beside = worktree.parent().unwrap_or(worktree);
            anyhow::ensure!(
                !beside.join(TEST_HOME_PUSH_FAILS).exists(),
                "head refused the push"
            );
            let head = std::fs::read_to_string(worktree.join(TEST_HOME_HEAD))?;
            log_test_push(worktree, home, "home", &head)?;
            let pushed = beside.join(TEST_HOME_PUSHED);
            let count = std::fs::read_to_string(&pushed).unwrap_or_default();
            std::fs::write(pushed, format!("{count}+"))?;
            Ok(HomePush {
                rewritten: None,
                wip: head.clone(),
                head,
            })
        })
    }

    fn push_home_orphaned<'a>(
        &'a self,
        home: &'a HomeRef,
        worktree: &'a Path,
        orphaned_at: &'a str,
        _timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<HomePush>> {
        Box::pin(async move {
            anyhow::ensure!(
                !self.fail_pushes.load(std::sync::atomic::Ordering::SeqCst),
                "head refused the push"
            );
            let beside = worktree.parent().unwrap_or(worktree);
            anyhow::ensure!(
                !beside.join(TEST_HOME_PUSH_FAILS).exists(),
                "head refused the push"
            );
            let head = std::fs::read_to_string(worktree.join(TEST_HOME_HEAD))?;
            log_test_push(worktree, home, &format!("orphaned/{orphaned_at}"), &head)?;
            Ok(HomePush {
                rewritten: None,
                wip: head.clone(),
                head,
            })
        })
    }

    fn head_commit<'a>(&'a self, worktree: &'a Path) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move { std::fs::read_to_string(worktree.join(TEST_HOME_HEAD)).ok() })
    }

    fn remove_home<'a>(&'a self, home_id: &'a HomeId) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move { self.storage.remove_home(home_id) })
    }

    fn touch_home(&self, home_id: &HomeId, now: std::time::SystemTime) {
        let _ = self.storage.touch_home(home_id, now);
    }

    fn home_last_used(&self, home_id: &HomeId) -> Option<std::time::SystemTime> {
        self.storage.home_last_used(home_id)
    }

    fn read_home_idle_purge(&self, home_id: &HomeId) -> Option<IdlePurgeMarker> {
        self.storage.read_home_idle_purge(home_id)
    }

    fn clear_home_idle_purge(&self, home_id: &HomeId) {
        self.storage.clear_home_idle_purge(home_id);
    }

    fn record_home_recreated_from_purge(&self, home_id: &HomeId, info: &HomePurgeRecreated) {
        let _ = self.storage.record_home_recreated_from_purge(home_id, info);
    }

    fn home_recreated_from_purge(&self, home_id: &HomeId) -> Option<HomePurgeRecreated> {
        self.storage.home_recreated_from_purge(home_id)
    }

    fn agent_seen_home_purge(&self, agent_id: &AgentId) -> Option<String> {
        self.storage.agent_seen_home_purge(agent_id)
    }

    fn mark_agent_seen_home_purge(&self, agent_id: &AgentId, purge_id: &str) {
        let _ = self.storage.mark_agent_seen_home_purge(agent_id, purge_id);
    }

    fn purge_idle_home<'a>(
        &'a self,
        home_id: &'a HomeId,
        purged_at: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(async move {
            anyhow::ensure!(
                !self.fail_removals.load(std::sync::atomic::Ordering::SeqCst),
                "the checkout could not be removed"
            );
            self.storage.purge_idle_home(home_id, purged_at)
        })
    }
}

#[cfg(test)]
mod base_commit_tests {
    use super::*;

    #[test]
    fn base_file_round_trips_and_lives_beside_worktree() {
        let dir = tempfile::tempdir().unwrap();
        let worktree = dir.path().join("work");
        let file = base_file(&worktree);
        assert_eq!(file, dir.path().join("base-commit"));
        assert_eq!(read_base(&file), None);

        write_base(&file, "a".repeat(40).as_str()).unwrap();
        assert_eq!(read_base(&file).as_deref(), Some("a".repeat(40).as_str()));

        write_base(&file, "b".repeat(40).as_str()).unwrap();
        assert_eq!(read_base(&file).as_deref(), Some("b".repeat(40).as_str()));
    }
}
