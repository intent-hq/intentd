//! `workspace.retire` (PROTOCOL §5.1): the Retired lifecycle state.
//!
//! Retiring deletes a workspace's checkout folder on disk to free space while
//! keeping every DB row (agents, conversations, notes, assets, tasks), so the
//! workspace stays viewable read-only. The flow reuses the two existing
//! teardown halves:
//!
//! - the `workspace.archive` active-work teardown (interrupt turns, cancel
//!   hooks / PR monitors / script monitors, detach guests) — run first when
//!   the workspace is still Active;
//! - the `workspace.delete` filesystem removal (worktree registration prune,
//!   rename to a trash path, parallel recursive removal) — minus the branch
//!   delete (the git branch is kept) and minus every row delete.
//!
//! Disk-backed mutations on a retired workspace are refused with
//! [`Error::WorkspaceRetired`] ([`Services::refuse_if_retired`]).
//!
//! Revive ([`Services::revive_retired_checkout`]) brings a retired workspace
//! back as a fresh blank checkout of the repository default branch, on a new
//! branch, at the same path. It is reached through `workspace.unarchive` /
//! `workspace.restore` and the turn-start auto-unarchive.

use std::path::{Path, PathBuf};

use intent_core::{AgentId, Error, Result, Workspace, WorkspaceId, WorkspaceStatus};

use crate::{
    cleanup_detached_worktree, cleanup_workspace_cow_checkout_locked,
    cleanup_workspace_worktree_locked, default_workspaces_root, git_ops, now_iso, publish_event,
    workspace_dir_candidates, workspace_updated_event, Services,
};

/// What an unarchive call did (`workspace.unarchive` / `workspace.restore` /
/// the turn-start auto-unarchive).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UnarchiveOutcome {
    /// An Archived workspace flipped back to Active; its folder was intact.
    Unarchived,
    /// A Retired workspace was revived as a fresh blank checkout on `branch`;
    /// `previous_branch` (kept in the repository) is where its old work lives.
    Revived {
        previous_branch: String,
        branch: String,
    },
}

/// The fresh checkout a revive provisioned and persisted.
pub(crate) struct RevivedCheckout {
    pub(crate) previous_branch: String,
    pub(crate) branch: String,
    pub(crate) base_commit_sha: String,
    /// The revive flip cleared the unchanged purge `statusMessage`.
    pub(crate) cleared_purge_status: bool,
}

/// What one retire attempt did.
#[derive(Debug)]
pub(crate) enum RetireAttempt {
    Retired(Box<Workspace>),
    /// The automatic purge declined: the workspace is no longer archived
    /// past the cutoff, or work appeared in a standalone folder under the
    /// fence.
    NoLongerDue,
    /// The automatic purge declined: a remote agent's machine has not
    /// confirmed its final stop, so it may still push into the folder.
    RemoteAgentsPending,
}

/// The refusal for a standalone folder whose remote agents' machines have
/// not confirmed their final stops: how many agents, on which machines.
fn remote_holds_refusal(
    id: &WorkspaceId,
    holds: &[intent_core::remote_launch::RemoteDrainHold],
) -> intent_core::RetireRefusal {
    let mut machines: Vec<intent_core::RetireRefusalMachine> = Vec::new();
    for hold in holds {
        match machines
            .iter_mut()
            .find(|m| m.machine_id == hold.machine_id)
        {
            Some(machine) => {
                machine.agents += 1;
                machine.online &= hold.online;
            }
            None => machines.push(intent_core::RetireRefusalMachine {
                machine_id: hold.machine_id.clone(),
                name: hold.machine_name.clone(),
                online: hold.online,
                agents: 1,
            }),
        }
    }
    intent_core::RetireRefusal {
        workspace_id: id.as_str().to_string(),
        reason: intent_core::RetireRefusalReason::RemoteAgents { machines },
    }
}

/// The wire `work` of a standalone folder scan verdict
/// ([`crate::local_work::LocalWorkRule::PurgeStandalone`]).
fn local_work_kind(verdict: &str) -> intent_core::RetireLocalWork {
    use intent_git::standalone_work::StandaloneWorkKind as Kind;
    match verdict {
        v if v == Kind::Uncommitted.as_str() => intent_core::RetireLocalWork::Uncommitted,
        v if v == Kind::Unpushed.as_str() => intent_core::RetireLocalWork::Unpushed,
        v if v == Kind::Stash.as_str() => intent_core::RetireLocalWork::Stash,
        v if v == Kind::ExternalWorktree.as_str() => intent_core::RetireLocalWork::ExternalWorktree,
        _ => intent_core::RetireLocalWork::Unknown,
    }
}

impl Services {
    /// Refuse a call that needs the workspace's folder on disk when the
    /// workspace is retired: `Err(Error::WorkspaceRetired)`. Any other
    /// state — and a missing workspace or read failure, which the caller's
    /// own lookup reports with its usual error — passes.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn refuse_if_retired(&self, workspace_id: &WorkspaceId) -> Result<()> {
        if workspace_id.is_chief() {
            return Ok(());
        }
        match self.store.get_workspace(workspace_id).await {
            Ok(ws) if ws.is_retired() => Err(retired_error(workspace_id)),
            _ => Ok(()),
        }
    }

    /// [`Self::refuse_if_retired`] for a call addressed only by `terminalId`
    /// (`terminal.write` / `resize` / `kill`): the terminal's owning
    /// workspace is resolved from the PTY registry. An unknown terminal
    /// passes; the handler reports it with its usual `NotFound`.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn refuse_terminal_if_retired(&self, terminal_id: &str) -> Result<()> {
        let Some(info) = intent_pty::PtyId::parse(terminal_id).and_then(|id| self.pty.info(id))
        else {
            return Ok(());
        };
        self.refuse_if_retired(&WorkspaceId::from(info.scope.as_str()))
            .await
    }

    /// `workspace.retire` body (see [`intent_core::WorkspaceApi::retire_workspace`]).
    pub(crate) async fn retire_workspace_op(
        &self,
        id: WorkspaceId,
        caller_agent_id: Option<AgentId>,
    ) -> Result<Workspace> {
        match self
            .retire_workspace_inner(id, caller_agent_id, None)
            .await?
        {
            RetireAttempt::Retired(ws) => Ok(*ws),
            other => Err(Error::Internal(format!(
                "a manual retire declined without an error: {other:?}"
            ))),
        }
    }

    /// Test helper wrapping [`Self::auto_retire_attempt`]: returns
    /// `Ok(Some(ws))` when retired and `Ok(None)` when the preconditions no
    /// longer hold or remote agents are still pending.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) async fn auto_retire_workspace_op(
        &self,
        id: WorkspaceId,
        archived_before: time::OffsetDateTime,
    ) -> Result<Option<Workspace>> {
        Ok(match self.auto_retire_attempt(id, archived_before).await? {
            RetireAttempt::Retired(ws) => Some(*ws),
            RetireAttempt::NoLongerDue | RetireAttempt::RemoteAgentsPending => None,
        })
    }

    /// The automatic-retire entry point (PROTOCOL §5.1 "Automatic retire"):
    /// retire `id` only if it is STILL archived (not Active, not already
    /// retired) with an `archivedAt` before `archived_before`, re-checked
    /// under the archive fence right before the flip. Never archives an
    /// Active workspace — a workspace unarchived (or unarchived and
    /// re-archived) after the sweep listed it is left alone. Returns why it
    /// declined when nothing changed.
    pub(crate) async fn auto_retire_attempt(
        &self,
        id: WorkspaceId,
        archived_before: time::OffsetDateTime,
    ) -> Result<RetireAttempt> {
        self.retire_workspace_inner(id, None, Some(archived_before))
            .await
    }

    /// Shared retire body. `archived_before` is `None` for a manual
    /// `workspace.retire` (always returns [`RetireAttempt::Retired`] or an
    /// error) and the automatic cutoff otherwise (see
    /// [`Self::auto_retire_attempt`]).
    async fn retire_workspace_inner(
        &self,
        id: WorkspaceId,
        caller_agent_id: Option<AgentId>,
        archived_before: Option<time::OffsetDateTime>,
    ) -> Result<RetireAttempt> {
        let still_due =
            |ws: &Workspace| archived_before.is_none_or(|cutoff| auto_retire_due(ws, cutoff));
        self.require_workspace_manager(&id, "workspace.retire")
            .await?;
        if id.is_chief() {
            return Err(Error::InvalidParams(
                "cannot retire the chief workspace".to_string(),
            ));
        }
        let current = self.store.get_workspace(&id).await?;
        if !still_due(&current) {
            return Ok(RetireAttempt::NoLongerDue);
        }
        if !current.is_retired() {
            retire_supported(&current)?;
            self.require_owned_worktree(&current)?;
            self.refuse_checkout_in_plain_folder(&current).await?;
            self.refuse_checkout_referenced_by_other_workspace(&current)
                .await?;
            // The automatic sweep already ran this scan; it re-runs under
            // the fence below.
            if archived_before.is_none() {
                self.refuse_remote_caller_purge(&current, caller_agent_id.as_ref())
                    .await?;
                self.refuse_standalone_work(&current, false).await?;
            }
            // A workspace inside its delete grace window is on its way out:
            // retiring it would race the committed delete.
            if self
                .pending_workspace_deletes
                .deadline(&crate::delete_grace::PendingDeleteSubject::Workspace(
                    id.clone(),
                ))?
                .is_some()
            {
                return Err(Error::InvalidParams(format!(
                    "workspace {id} has a pending delete; cancel it before retiring"
                )));
            }
        }
        if current.is_retired() {
            // Idempotent: the folder is already gone.
            let mut ws = current;
            ws.activity = self.workspace_activity(&ws.id);
            self.attach_workspace_membership(&mut ws).await;
            return Ok(RetireAttempt::Retired(Box::new(ws)));
        }
        // Active → run the full archive teardown first (interrupt turns,
        // cancel hooks / PR monitors / script monitors, detach guests) and
        // its `workspace:updated` archived delta. An already-archived
        // workspace went through it when it was archived.
        // The archive script runs below, right before the folder goes.
        if !current.archived {
            self.archive_workspace_inner(id.clone(), caller_agent_id.clone(), false, false)
                .await?
                .ok_or_else(|| Error::Internal("manual archive refused".into()))?;
        }
        // Same fence as archive ↔ unarchive, held from before the script
        // stop through the whole destructive tail (flip, uploads, agents,
        // terminals, folder sweep — the guard moves into the sweep task): a
        // revive waits for it, so this teardown never acts on a revived
        // workspace's new turn, scripts, terminals, uploads or checkout.
        // Nothing below waits on a turn (`stop_many` aborts workers) or takes
        // the fence (script stops only take script locks), so a turn start
        // blocked on this fence cannot deadlock it.
        let fence = self.archive_fence.acquire(&id).await?;
        // Automatic retire re-checks under the fence (archive ↔ unarchive
        // serialize on it), BEFORE anything is torn down: an unarchive that
        // landed after the sweep listed the workspace always wins, and its
        // resumed scripts and checkout are left untouched.
        let fresh = self.store.get_workspace(&id).await?;
        if archived_before.is_some() && !still_due(&fresh) {
            return Ok(RetireAttempt::NoLongerDue);
        }
        // Manual retire: an unarchive that won the fence makes the workspace
        // live again — refuse before stopping its resumed scripts.
        if !fresh.archived && !fresh.is_retired() {
            return Err(Error::InvalidInput(format!(
                "workspace {id} was unarchived while it was being retired"
            )));
        }
        // Ownership is re-proved on the fresh row under the fence: a
        // `worktreePath` written after the first check must not steer the
        // destructive tail at a folder the daemon cannot prove it owns.
        if !fresh.is_retired() {
            retire_supported(&fresh)?;
            self.require_owned_worktree(&fresh)?;
            self.refuse_checkout_in_plain_folder(&fresh).await?;
            self.refuse_checkout_referenced_by_other_workspace(&fresh)
                .await?;
        }
        // Stop every running script and refuse new launches until the folder
        // is gone, so nothing writes into the checkout being removed. After
        // the flip below, `script.start` is refused by the retired guard.
        let scripts_closed = self
            .ports
            .runtime()
            .close_workspace_scripts(self, &id)
            .await;
        // A Retired workspace must hold no live or admitted script (the
        // script admission guards rely on it): if any could not be stopped
        // and settled, abort before the flip. Dropping the guard releases
        // the closing mark; the workspace stays Archived and the automatic
        // sweep retries on its next pass.
        if !scripts_closed.unsettled().is_empty() {
            return Err(Error::Internal(format!(
                "workspace {id}: scripts {:?} could not be stopped and settled; \
                 retire aborted, the workspace stays archived",
                scripts_closed.unsettled()
            )));
        }
        // A standalone checkout's branches exist only in its folder: the work
        // gate is re-run here, under the fence, once the writers that can
        // still commit into an archived workspace are stopped (scripts above,
        // terminals and remote agents here), and before the flip. A refusal
        // leaves the workspace archived; dropping the guard reopens script
        // launches.
        let mut drained: Vec<AgentId> = Vec::new();
        if !fresh.is_retired() && is_standalone_checkout(&fresh) {
            for terminal in self.pty.list_scope(id.as_str()) {
                self.pty.kill(terminal).await;
            }
            match self
                .drain_remote_agents_for_purge(&fresh, caller_agent_id.as_ref())
                .await?
            {
                Ok(stopped) => drained = stopped,
                Err(_) if archived_before.is_some() => {
                    return Ok(RetireAttempt::RemoteAgentsPending);
                }
                Err(refusal) => return Err(Error::RetireRefused(Box::new(refusal))),
            }
            if self
                .refuse_standalone_work(&fresh, archived_before.is_some())
                .await?
            {
                return Ok(RetireAttempt::NoLongerDue);
            }
        }
        let retired_at = now_iso();
        let ws = {
            // The flip guards the archive fence's lease (as archive's flip
            // does) on top of the caller's: a holder whose fence lease
            // lapsed (another process may have unarchived and re-archived
            // the workspace since) flips nothing. The steps after it guard
            // neither (`finish_retire`).
            crate::lifecycle_fence::park(
                crate::lifecycle_fence::steps::RETIRE_WORKSPACE_BEFORE_FLIP,
                id.as_str(),
            )
            .await;
            fence.check()?;
            let flipped = fence
                .guard_writes(self.store.retire_workspace_if_archived(&id, &retired_at))
                .await?;
            let ws = self.store.get_workspace(&id).await?;
            if !flipped && !ws.is_retired() {
                // A concurrent unarchive won the race: the workspace is live
                // again, so its folder must not be deleted.
                return Err(Error::InvalidInput(format!(
                    "workspace {id} was unarchived while it was being retired"
                )));
            }
            if flipped {
                publish_event(
                    self.event_bus.as_ref(),
                    workspace_updated_event(
                        &id,
                        &serde_json::json!({
                            "status": WorkspaceStatus::Retired,
                            "retiredAt": ws.retired_at,
                            "archived": true,
                            "archivedAt": ws.archived_at,
                            "statusMessage": ws.status_message,
                        }),
                    ),
                )
                .await;
            }
            ws
        };
        // From here on the purge is committed: the rest guards none of the
        // caller's leases (the auto-retire job's lease), so a caller that
        // loses its lease (or is dropped: the job runs each purge on a task
        // of its own) cannot leave a retired workspace with its folder, its
        // agents or its remote final stops behind. The archive fence stays
        // held until the folder sweep ends.
        let ws = intent_store::LeaseWriteGuards::default()
            .scope(self.finish_retire(ws, current.archived, caller_agent_id, drained, fence))
            .await?;
        Ok(RetireAttempt::Retired(Box::new(ws)))
    }

    /// The purge after its Retired flip committed: abort uploads, stop the
    /// agents (remote ones get final stops) and terminals, run or wait for
    /// the archive script, and remove the folder (on a detached task holding
    /// `fence`). `was_archived` = the workspace was archived before this
    /// retire (its archive script ran at archive time).
    async fn finish_retire(
        &self,
        ws: Workspace,
        was_archived: bool,
        caller_agent_id: Option<AgentId>,
        drained: Vec<AgentId>,
        fence: crate::ArchiveFenceGuard,
    ) -> Result<Workspace> {
        let id = ws.id.clone();
        crate::lifecycle_fence::park(
            crate::lifecycle_fence::steps::RETIRE_WORKSPACE_AFTER_FLIP,
            id.as_str(),
        )
        .await;
        // In-flight attachment uploads would otherwise keep staging chunks
        // and could commit into the deleted folder. After the flip, so a
        // `begin` racing this sweep is refused by the retired gate instead.
        self.abort_workspace_attachment_uploads(&id).await;
        // Stop the agents' provider processes (rows, transcripts and queues
        // are kept — `agent.stop` semantics): their working directory is
        // about to disappear. The initiating agent is excluded for the same
        // reason as the archive interrupt sweep: it is blocked on this call.
        // Desktop control and consent prompts end for every agent, the caller
        // included, before the provider processes stop.
        self.desktop_terminate_workspace(&id).await;
        self.release_retired_workspace_agents(&id).await;
        match self
            .store
            .delete_finished_pr_monitors_for_workspace(&id)
            .await
        {
            Ok(removed) if removed > 0 => {
                tracing::info!(
                    workspace = %id,
                    removed,
                    "retire: deleted finished PR monitor rows"
                );
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(
                    workspace = %id,
                    error = %e,
                    "retire: failed to delete finished PR monitor rows; retention sweep will retry"
                );
            }
        }
        if let Some(manager) = self.agent_manager() {
            let sessions = self.store.list_agent_session_summaries(&id).await?;
            let ids: Vec<AgentId> = sessions
                .into_iter()
                .map(|s| s.id.clone())
                .filter(|a| Some(a) != caller_agent_id.as_ref())
                .collect();
            // Remote agents get final stops, recorded before the checkout
            // goes: their machines push to the workspace's repository, which
            // retire keeps, then remove their checkouts.
            // A standalone checkout IS that repository: its remote agents
            // were drained above, before the folder scan.
            let undrained: Vec<AgentId> = ids
                .iter()
                .filter(|a| !drained.contains(a))
                .cloned()
                .collect();
            self.feature_remote_launch_port()
                .final_stop(
                    self,
                    &undrained,
                    intent_core::remote_launch::FinalStopReason::WorkspaceRetired,
                )
                .await;
            if !ids.is_empty() {
                drop(manager.stop_many(&ids).await);
            }
        }
        // Kill the workspace's terminals: their shells run inside the folder
        // being removed, and a terminal addressed only by `terminalId` would
        // otherwise keep writing into a retired workspace.
        for terminal in self.pty.list_scope(id.as_str()) {
            self.pty.kill(terminal).await;
        }
        if let Some(worktree) = git_ops::worktree_path(&ws) {
            self.git_status_cache.evict(&worktree);
        }
        // An Active workspace runs its archive script here, with its agents
        // and terminals stopped; an archived one ran it at archive time.
        if was_archived {
            self.wait_for_archive_script(&id).await;
        } else if let Some(claimed) = self
            .claim_archive_script(&ws, crate::feature_ports::ArchiveScriptTrigger::Retire)
            .await
        {
            self.run_claimed_archive_script(claimed, true).await;
        }
        self.remove_retired_checkout(&ws, fence).await;
        let mut ws = ws;
        ws.activity = self.workspace_activity(&ws.id);
        self.attach_workspace_membership(&mut ws).await;
        Ok(ws)
    }

    /// A remote agent of a standalone checkout cannot purge its own
    /// workspace: its machine pushes into the folder and it cannot be
    /// stopped mid-call. Refused before anything changes; any other caller
    /// or checkout passes.
    async fn refuse_remote_caller_purge(
        &self,
        ws: &Workspace,
        caller: Option<&AgentId>,
    ) -> Result<()> {
        let Some(caller) = caller.filter(|_| is_standalone_checkout(ws)) else {
            return Ok(());
        };
        match self.store.get_remote_agent(caller).await? {
            Some(record) if record.workspace_id == ws.id => Err(Error::InvalidInput(format!(
                "workspace {} cannot be retired by its own remote agent {caller}: its machine \
                 pushes into the folder; retire it from the app or another agent",
                ws.id
            ))),
            _ => Ok(()),
        }
    }

    /// Before a standalone checkout's folder goes: its remote agents' machines
    /// push their work refs into it (it IS the workspace's repository), so
    /// each remote agent gets a final stop and the purge waits a bounded time
    /// for the machines' last pushes
    /// ([`crate::feature_ports::RemoteLaunchPort::drain_for_purge`]). Returns
    /// the agents stopped, or, while a final stop is still pending (a
    /// machine offline or slow, or an earlier delete's stop), the refusal
    /// naming the machines; the stops stay recorded and keep being resent.
    /// A later retire stops the agents again; a machine that already
    /// removed their checkouts acknowledges that at once. A remote agent purging its own workspace is
    /// refused: it cannot be stopped mid-call.
    async fn drain_remote_agents_for_purge(
        &self,
        ws: &Workspace,
        caller: Option<&AgentId>,
    ) -> Result<std::result::Result<Vec<AgentId>, intent_core::RetireRefusal>> {
        let agents: Vec<AgentId> = self
            .store
            .list_agent_session_summaries(&ws.id)
            .await?
            .into_iter()
            .map(|s| s.id.clone())
            .filter(|a| Some(a) != caller)
            .collect();
        let drain = self
            .feature_remote_launch_port()
            .drain_for_purge(self, &ws.id, &agents)
            .await?;
        if drain.holds.is_empty() {
            if !drain.stopped.is_empty() {
                tracing::info!(workspace = %ws.id, agents = drain.stopped.len(), "purge: remote agents stopped and their work saved into the folder");
            }
            return Ok(Ok(drain.stopped));
        }
        tracing::info!(
            workspace = %ws.id,
            holds = ?drain.holds.iter().map(|h| (h.agent_id.as_str(), h.machine_name.as_str(), h.online)).collect::<Vec<_>>(),
            "purge: remote agents have not confirmed their final stop; kept"
        );
        Ok(Err(remote_holds_refusal(&ws.id, &drain.holds)))
    }

    /// Revive a retired workspace's checkout (PROTOCOL §5.1 "Revive"):
    /// provision a fresh linked worktree at the persisted `worktreePath` from
    /// the repository default branch on a NEW branch (the old branch, kept by
    /// retire, gets a `-N` suffix so it is never reused or touched), then flip
    /// the row Retired → Active with the new `branch` / `baseCommitSha`.
    ///
    /// The caller holds the workspace's archive fence: the retire folder
    /// sweep takes the same fence, so it can never delete the new checkout.
    /// A leftover folder at the path (a revive that won the race against the
    /// retire sweep) is detached and trashed first. Returns `None` when the
    /// row is no longer retired (nothing provisioned). On a failed row flip
    /// the new worktree and branch are removed again (best-effort).
    ///
    /// The flip also leaves the one-time folder-purged prompt notice
    /// ([`crate::agent_manager::workspace_revived_prompt_notice`]) pending on
    /// every agent session except `triggering_agent` (whose own turn carries
    /// it), in the same store transaction, so no turn can observe the
    /// revived workspace before its notice is durable.
    pub(crate) async fn revive_retired_checkout(
        &self,
        ws: &Workspace,
        triggering_agent: Option<&AgentId>,
    ) -> Result<Option<RevivedCheckout>> {
        retire_supported(ws)?;
        // A cloud tenant or self-hosted orchestrator without head-execution
        // opt-in makes no checkout on the server without a machine or sandbox
        // home. Archive ended the old home and the revived workspace is
        // re-homed after this, so check (writing nothing) that a home can be
        // chosen now, as `workspace.create` does: no machine fails
        // `no-agent-machine`, and a daemon without homes refuses.
        if (!self.host_isolation_policy().allow_head_execution
            || !self.repository_host().holds_local_mirror())
            && self.choose_workspace_home(false, None).await?.is_none()
        {
            self.require_head_execution("reviving a retired checkout")?;
            return Err(Error::InvalidParams(
                "reviving a retired checkout requires a connected machine or sandbox home".into(),
            ));
        }
        // Same ownership proof as retire: revive detaches whatever sits at
        // the persisted path, so that path must be daemon-owned.
        self.require_owned_worktree(ws)?;
        // Never provision (or detach) inside a plain folder (§5.1) that now
        // sits at the persisted checkout's place.
        self.refuse_checkout_in_plain_folder(ws).await?;
        let (Some(repo), Some(wt)) = (
            ws.repository_path.as_deref().map(PathBuf::from),
            ws.worktree_path.as_deref().map(PathBuf::from),
        ) else {
            return Err(retired_error(&ws.id));
        };
        let previous_branch = ws.branch.clone();
        let name = ws.id.0.clone();
        let checkout_mode = ws.checkout_mode;
        let standalone = is_standalone_checkout(ws);
        let (branch, sha, trash) = if standalone {
            self.provision_standalone_revive(ws, &wt, &previous_branch)
                .await?
        } else {
            let repo = repo.clone();
            let wt = wt.clone();
            let previous = previous_branch.clone();
            let store = self.store.clone();
            let checkout_lifecycle = (*self.checkout_lifecycle).clone();
            let ws_id = ws.id.clone();
            self.worktree_locks
                .with_lock(&repo.clone(), move || async move {
                    let trash = if wt.exists() {
                        let _lifecycle_lock = checkout_lifecycle.lock().await;
                        let ref_guard = crate::checkout_ownership::CheckoutReferenceGuard::load(
                            &store,
                            &checkout_lifecycle,
                            Some(&ws_id),
                            None,
                        )
                        .await;
                        if !crate::checkout_ownership::CheckoutReferenceGuard::checkout_removable(
                            &ref_guard,
                            &wt,
                            "workspace.revive",
                        ) {
                            return Err(Error::InvalidParams(format!(
                                "cannot revive workspace {ws_id}: leftover checkout at {} is referenced by another workspace",
                                wt.display()
                            )));
                        }
                        let (repo_d, wt_d, name_d) = (repo.clone(), wt.clone(), name.clone());
                        tokio::task::spawn_blocking(move || -> Result<_> {
                            // Only a linked worktree registered in the
                            // source repository is detached; any other
                            // folder at the path is left untouched.
                            if !intent_git::worktree::is_registered_worktree(&repo_d, &wt_d) {
                                return Err(Error::RetireUnsupported {
                                    workspace_id: name_d,
                                    checkout_mode,
                                    plain_folder: false,
                                });
                            }
                            intent_git::worktree::detach_worktree(&repo_d, &wt_d)
                        })
                        .await
                        .map_err(|e| Error::Internal(format!("revive detach task failed: {e}")))??
                    } else {
                        None
                    };
                    let repo_host = self.repository_host();
                    tokio::task::spawn_blocking(move || -> Result<_> {
                        let base = intent_git::branches::repo_default_branch(&repo)?;
                        let desired = if previous.is_empty() {
                            "revived".to_string()
                        } else {
                            previous
                        };
                        let branch =
                            intent_git::branches::ensure_unique_branch_name(&repo, &desired)?;
                        let sha = repo_host.provision_worktree(
                            &repo,
                            &name,
                            &wt,
                            &branch,
                            Some(&base),
                            "origin",
                        )?;
                        Ok((branch, sha, trash))
                    })
                    .await
                    .map_err(|e| Error::Internal(format!("revive provisioning task failed: {e}")))?
                })
                .await?
        };
        if let Some(trash) = trash {
            let removal = async move {
                let _ =
                    tokio::task::spawn_blocking(move || cleanup_detached_worktree(&trash)).await;
            };
            drop(self.store_tasks.spawn_draining(removal));
        }
        let notice =
            crate::agent_manager::workspace_revived_prompt_notice(&previous_branch, &branch);
        let flipped = self
            .store
            .revive_workspace_if_retired_with_notice(
                &ws.id,
                &branch,
                Some(&sha),
                &now_iso(),
                Some((
                    intent_core::PENDING_WORKSPACE_PURGE_NOTICE_KEY,
                    &notice,
                    triggering_agent,
                )),
            )
            .await;
        if !matches!(flipped, Ok(true)) {
            // Roll back the checkout this call provisioned: the row is not
            // (or no longer) retired, or the write failed.
            let (repo, wt, branch) = (repo.clone(), wt.clone(), branch.clone());
            self.worktree_locks
                .with_lock(&repo.clone(), move || async move {
                    let _ = tokio::task::spawn_blocking(move || {
                        let (trash, _) = if standalone {
                            cleanup_workspace_cow_checkout_locked(&wt)
                        } else {
                            cleanup_workspace_worktree_locked(&repo, &wt, &branch, true)
                        };
                        if let Some(trash) = trash {
                            cleanup_detached_worktree(&trash);
                        }
                    })
                    .await;
                })
                .await;
            return flipped.map(|_| None);
        }
        // The new branch is daemon-generated: `workspace.delete` may remove
        // it (best-effort, like workspace.create's flag write). A standalone
        // checkout's delete never touches branches; the flag is harmless.
        if let Err(e) = self
            .store
            .set_workspace_branch_auto_generated(&ws.id, true)
            .await
        {
            tracing::warn!(workspace = %ws.id.as_str(), error = %e, "revive: branch flag write failed");
        }
        self.git_status_cache.evict(&wt);
        if let Err(e) = self
            .ports
            .remote_launch()
            .reset_revived_workspace(self, &ws.id, &wt, &sha)
            .await
        {
            tracing::warn!(
                workspace = %ws.id.as_str(),
                error = %e,
                "revive: failed to reset remote agent state"
            );
        }
        Ok(Some(RevivedCheckout {
            previous_branch,
            branch,
            base_commit_sha: sha,
            cleared_purge_status: ws.status_message.as_deref()
                == Some(intent_core::WORKSPACE_PURGED_STATUS_MESSAGE),
        }))
    }

    /// Refuse to retire a workspace whose checkout, or its `<root>/<id>`
    /// parent, overlaps a plain-folder workspace's folder (§5.1): the purge
    /// would delete the user's files. `retire-unsupported` with
    /// `plainFolder: true`, so the automatic purge skips it for good. A
    /// failed plain-folder lookup refuses with the lookup error (retried).
    async fn refuse_checkout_in_plain_folder(&self, ws: &Workspace) -> Result<()> {
        let Some(wt) = ws.worktree_path.as_deref().filter(|p| !p.is_empty()) else {
            return Ok(());
        };
        let guard = Ok(crate::plain_folder::PlainFolderGuard::load(&self.store).await?);
        if !crate::plain_folder::PlainFolderGuard::checkout_removable(
            &guard,
            Path::new(wt),
            "workspace.retire",
        ) {
            return Err(Error::RetireUnsupported {
                workspace_id: ws.id.as_str().to_string(),
                checkout_mode: None,
                plain_folder: true,
            });
        }
        Ok(())
    }

    async fn refuse_checkout_referenced_by_other_workspace(&self, ws: &Workspace) -> Result<()> {
        let Some(wt) = ws.worktree_path.as_deref().filter(|p| !p.is_empty()) else {
            return Ok(());
        };
        let guard = Ok(crate::checkout_ownership::CheckoutReferenceGuard::load(
            &self.store,
            &self.checkout_lifecycle,
            Some(&ws.id),
            None,
        )
        .await?);
        if !crate::checkout_ownership::CheckoutReferenceGuard::checkout_removable(
            &guard,
            Path::new(wt),
            "workspace.retire",
        ) {
            return Err(Error::InvalidParams(format!(
                "cannot retire workspace {}: its checkout is still referenced by another workspace",
                ws.id
            )));
        }
        Ok(())
    }

    /// Ownership proof before anything is deleted (the `workspace.delete`
    /// root-anchored rule): the checkout's parent directory is named after
    /// the workspace id AND sits under a root the daemon provisions into
    /// (the boot workspaces root or the configured
    /// `workspace.worktreesLocation`), checked on the canonical path
    /// ([`resolve_within_root`]: no `..`, no symlinked ancestor escaping the
    /// root, a missing checkout judged by its nearest existing ancestor). A
    /// persisted path that fails it is a
    /// folder the daemon cannot prove it created, so retire is refused with
    /// `retire-unsupported` and nothing changes. A present folder must also
    /// be a linked worktree registered in the source repository — or, for a
    /// standalone (`cow` / `direct`) checkout, its own repository
    /// (`repositoryPath == worktreePath`, a real `.git` directory).
    pub(crate) fn require_owned_worktree(&self, ws: &Workspace) -> Result<()> {
        let workspaces_root = self
            .workspaces_root
            .clone()
            .unwrap_or_else(default_workspaces_root);
        let worktrees_location = self.configured_worktrees_location();
        let owned = ws.worktree_path.as_deref().is_some_and(|wt| {
            crate::checkout_parent_is_workspace_dir(wt, &ws.id)
                && std::iter::once(workspaces_root.as_path())
                    .chain(worktrees_location.as_deref())
                    .any(|root| {
                        // Canonical, not lexical: the resolved checkout's
                        // `<id>` parent must sit strictly inside the root.
                        resolve_within_root(std::path::Path::new(wt), root).is_some_and(
                            |resolved| {
                                crate::checkout_parent_is_workspace_dir(
                                    &resolved.to_string_lossy(),
                                    &ws.id,
                                ) && resolved.parent().is_some_and(|parent| {
                                    resolve_within_root(parent, root).is_some()
                                })
                            },
                        )
                    })
        });
        // …and the folder must be a linked worktree registered in its source
        // repository, or a standalone checkout that is its own repository (a
        // folder that is already gone has nothing to delete).
        let registered = owned
            && ws.worktree_path.as_deref().is_some_and(|wt| {
                let wt = std::path::Path::new(wt);
                if is_standalone_checkout(ws) {
                    return ws.repository_path.as_deref() == ws.worktree_path.as_deref()
                        && (!wt.exists()
                            || std::fs::symlink_metadata(wt.join(".git"))
                                .is_ok_and(|m| m.file_type().is_dir()));
                }
                !wt.exists()
                    || ws.repository_path.as_deref().is_some_and(|repo| {
                        intent_git::worktree::is_registered_worktree(std::path::Path::new(repo), wt)
                    })
            });
        if registered {
            Ok(())
        } else {
            Err(Error::RetireUnsupported {
                workspace_id: ws.id.as_str().to_string(),
                checkout_mode: ws.checkout_mode,
                plain_folder: false,
            })
        }
    }

    /// The work gate for retiring a standalone (`cow` / `direct`) checkout,
    /// whose branches exist only in its folder
    /// ([`crate::local_work::LocalWorkRule::PurgeStandalone`]); a linked
    /// worktree passes. Blocking work refuses a manual retire with
    /// [`Error::RetireRefused`]; for the automatic purge (`auto`) it returns
    /// `Ok(true)` so the sweep skips the workspace and retries next time.
    pub(crate) async fn refuse_standalone_work(&self, ws: &Workspace, auto: bool) -> Result<bool> {
        if !is_standalone_checkout(ws) {
            return Ok(false);
        }
        match self
            .blocked_by_local_work(ws, crate::local_work::LocalWorkRule::PurgeStandalone)
            .await
        {
            None => Ok(false),
            Some(_) if auto => Ok(true),
            Some(verdict) => Err(Error::RetireRefused(Box::new(intent_core::RetireRefusal {
                workspace_id: ws.id.as_str().to_string(),
                reason: intent_core::RetireRefusalReason::LocalWork {
                    work: local_work_kind(verdict),
                },
            }))),
        }
    }

    /// Provision the fresh checkout for reviving a standalone (`cow` /
    /// `direct`) workspace: its folder was its repository, so the new one is
    /// a plain clone of the repository cache the workspace was hydrated from
    /// ([`standalone_revive_cache`]), with `origin` set to the cache's
    /// upstream, on a new branch cut from the cache's default branch. A
    /// leftover standalone checkout at the path is renamed to trash first
    /// (returned for removal). A cache the repo cache upkeep deleted is
    /// cloned again from the URL it recorded. No cache refuses with
    /// `InvalidInput`; the workspace stays retired.
    async fn provision_standalone_revive(
        &self,
        ws: &Workspace,
        wt: &Path,
        previous_branch: &str,
    ) -> Result<(String, String, Option<PathBuf>)> {
        let cache = match standalone_revive_cache(ws, wt) {
            Some(cache) => Some(cache),
            None => self.reclone_evicted_revive_cache(ws, wt).await,
        };
        let cache = cache.ok_or_else(|| {
            Error::InvalidInput(format!(
                "workspace {} cannot be revived: its folder was its own repository and no \
                 repository cache holds that repository; create a new workspace instead",
                ws.id
            ))
        })?;
        let name = ws.id.0.clone();
        let ws_id = ws.id.clone();
        let checkout_mode = ws.checkout_mode;
        let wt = wt.to_path_buf();
        let previous = previous_branch.to_string();
        let store = self.store.clone();
        let checkout_lifecycle = (*self.checkout_lifecycle).clone();
        self.worktree_locks
            .with_lock(&wt.clone(), move || async move {
                let trash = if wt.exists() {
                    let _lifecycle_lock = checkout_lifecycle.lock().await;
                    let ref_guard = crate::checkout_ownership::CheckoutReferenceGuard::load(
                        &store,
                        &checkout_lifecycle,
                        Some(&ws_id),
                        None,
                    )
                    .await;
                    if !crate::checkout_ownership::CheckoutReferenceGuard::checkout_removable(
                        &ref_guard,
                        &wt,
                        "workspace.revive",
                    ) {
                        return Err(Error::InvalidParams(format!(
                            "cannot revive workspace {ws_id}: leftover checkout at {} is referenced by another workspace",
                            wt.display()
                        )));
                    }
                    let (wt_d, name_d) = (wt.clone(), name.clone());
                    tokio::task::spawn_blocking(move || -> Result<_> {
                        if !std::fs::symlink_metadata(wt_d.join(".git"))
                            .is_ok_and(|m| m.file_type().is_dir())
                        {
                            return Err(Error::RetireUnsupported {
                                workspace_id: name_d,
                                checkout_mode,
                                plain_folder: false,
                            });
                        }
                        intent_git::worktree::detach_checkout_dir(&wt_d)
                    })
                    .await
                    .map_err(|e| Error::Internal(format!("revive detach task failed: {e}")))??
                } else {
                    None
                };
                let repo_host = self.repository_host();
                intent_git::repo_cache::with_cache_lock_blocking(&cache.clone(), move || {
                    let base = intent_git::branches::repo_default_branch(&cache)?;
                    let origin = repo_host.remote_url(&cache, "origin")?.ok_or_else(|| {
                        Error::InvalidInput(format!(
                            "workspace {name} cannot be revived: the repository cache has no origin"
                        ))
                    })?;
                    // The old branch is on the remote (the purge required
                    // it) but not necessarily in the cache: never reuse its
                    // name, start at `<previous>-2`.
                    let branch = if previous.is_empty() {
                        intent_git::branches::ensure_unique_branch_name(&cache, "revived")?
                    } else {
                        let mut n = 2u32;
                        loop {
                            let candidate = format!("{previous}-{n}");
                            if intent_git::branches::ensure_unique_branch_name(&cache, &candidate)?
                                == candidate
                            {
                                break candidate;
                            }
                            n += 1;
                        }
                    };
                    let sha = repo_host.provision_direct_checkout(
                        &cache,
                        &wt,
                        &origin,
                        &branch,
                        Some(&base),
                        None,
                    )?;
                    Ok((branch, sha, trash))
                })
                .await
            })
            .await
    }

    /// Clone the revive cache again when the repo cache upkeep evicted it
    /// (no live workspace used the repository), from the clone URL the
    /// eviction recorded. `None` when there is no record or the clone fails.
    async fn reclone_evicted_revive_cache(&self, ws: &Workspace, wt: &Path) -> Option<PathBuf> {
        let (cache_root, owner, name) = standalone_revive_slot(ws, wt)?;
        let url = intent_git::repo_cache::upkeep::evicted_origin_url(&cache_root, &owner, &name)?;
        let egress_policy = self.egress_policy();
        if let Err(error) =
            crate::cloud_clone_url::check_for_policy(self.tenant_kind(), &egress_policy, &url).await
        {
            tracing::warn!(workspace = %ws.id, %error, "revive: evicted repository cache URL refused by egress policy");
            return None;
        }
        let token = crate::github_git_token_for_url(
            self.settings_registry.as_deref(),
            &url,
            self.secret_source(),
        )
        .await;
        match self
            .repository_host()
            .ensure_cached_repo_with_egress(
                &cache_root,
                &url,
                &owner,
                &name,
                token.as_deref(),
                None,
                !egress_policy.is_restricted(),
                &egress_policy,
            )
            .await
        {
            Ok(cache) => Some(cache),
            Err(error) => {
                tracing::warn!(workspace = %ws.id, %error, "revive: the evicted repository cache could not be cloned again");
                None
            }
        }
    }

    /// Remove a retired workspace's worktree from disk: under the per-repo
    /// worktree lock, prune the git worktree registration and rename the
    /// checkout to a trash path (so it is gone from its path when this
    /// returns), keeping the branch; then, on a detached task, recursively
    /// remove the trash and sweep the daemon-owned `<parent>/<id>/`
    /// directory (the same candidates `workspace.delete` sweeps).
    /// Best-effort: failures are logged and the workspace stays retired.
    ///
    /// `fence` is the retire's archive-fence guard, held since the row flip
    /// and released only when the folder sweep finishes: a revive takes the
    /// same fence before provisioning at the same path, so the sweep can
    /// never delete a revived checkout.
    async fn remove_retired_checkout(&self, ws: &Workspace, fence: crate::ArchiveFenceGuard) {
        // Last ownership proof on the flipped row itself: nothing is
        // detached unless the path is daemon-owned and still registered.
        if let Err(e) = self.require_owned_worktree(ws) {
            tracing::warn!(workspace = %ws.id.as_str(), error = %e, "retire: checkout not provably daemon-owned; folder left in place");
            drop(fence);
            return;
        }
        let workspaces_root = self
            .workspaces_root
            .clone()
            .unwrap_or_else(default_workspaces_root);
        let worktrees_location = self.configured_worktrees_location();
        // [`retire_supported`] admitted only a daemon-owned checkout (a
        // linked worktree or a standalone `cow` / `direct` clone, not
        // skipIsolation / remote), so both paths are present.
        // Never a plain folder (§5.1 "Plain-folder workspaces"): loaded
        // BEFORE anything is detached, renamed or removed. A checkout (or its
        // `<root>/<id>` parent: trash sibling, metadata, empty-parent removal)
        // overlapping a plain folder is left entirely alone, as is every
        // id-derived candidate; a failed lookup keeps everything (fail
        // closed). The up-front refusal in `retire_workspace_inner` normally
        // stops this earlier.
        let plain_guard = crate::plain_folder::PlainFolderGuard::load(&self.store).await;
        let checkout_removable = ws
            .worktree_path
            .as_deref()
            .filter(|p| !p.is_empty())
            .map(Path::new)
            .is_none_or(|wt| {
                crate::plain_folder::PlainFolderGuard::checkout_removable(
                    &plain_guard,
                    wt,
                    "workspace.retire checkout",
                )
            });
        if !checkout_removable {
            return;
        }
        let worktree_path = ws.worktree_path.clone().filter(|p| !p.is_empty());
        let repo_dir = ws
            .repository_path
            .as_deref()
            .filter(|p| !p.is_empty())
            .map(PathBuf::from);
        let mut trash: Option<PathBuf> = None;
        if let (Some(repo_dir), Some(wt)) = (repo_dir, worktree_path.as_deref().map(PathBuf::from))
        {
            let branch = ws.branch.clone();
            let repo = repo_dir.clone();
            let standalone = is_standalone_checkout(ws);
            let store_for_retire = self.store.clone();
            let lifecycle_for_retire = (*self.checkout_lifecycle).clone();
            let ws_id_for_retire = ws.id.clone();
            trash = self
                .worktree_locks
                .with_lock(&repo_dir, move || async move {
                    let _lifecycle_guard = lifecycle_for_retire.lock().await;
                    let ref_guard = crate::checkout_ownership::CheckoutReferenceGuard::load(
                        &store_for_retire,
                        &lifecycle_for_retire,
                        Some(&ws_id_for_retire),
                        None,
                    )
                    .await;
                    if !crate::checkout_ownership::CheckoutReferenceGuard::checkout_removable(
                        &ref_guard,
                        &wt,
                        "workspace.retire checkout",
                    ) {
                        return None;
                    }
                    // A standalone checkout is its own repository: rename it
                    // to trash, with no worktree prune against a source
                    // repository. A linked worktree is detached keeping its
                    // branch (`branch_auto_generated = false`: only a delete
                    // removes it).
                    let task = tokio::task::spawn_blocking(move || {
                        if standalone {
                            cleanup_workspace_cow_checkout_locked(&wt)
                        } else {
                            cleanup_workspace_worktree_locked(&repo, &wt, &branch, false)
                        }
                    })
                    .await;
                    match task {
                        Ok((trash, _)) => trash,
                        Err(e) => {
                            tracing::warn!(error = %e, "workspace.retire: worktree detach task failed");
                            None
                        }
                    }
                })
                .await;
        }
        // Sweep only candidates that canonically resolve inside a managed
        // root: a `<root>/<id>` that is a symlink to elsewhere is skipped.
        // Atomically detach each unreferenced candidate under the lifecycle
        // gate before spawning unlocked recursive removal.
        let mut detached_dirs: Vec<PathBuf> = Vec::new();
        for dir in workspace_dir_candidates(
            &ws.id,
            worktree_path.as_deref(),
            &workspaces_root,
            worktrees_location.as_deref(),
        )
        .into_iter()
        .filter(|dir| {
            std::iter::once(workspaces_root.as_path())
                .chain(worktrees_location.as_deref())
                .any(|root| resolve_within_root(dir, root).is_some())
        }) {
            if let crate::checkout_ownership::DetachDirOutcome::Detached(trash_dir) =
                crate::checkout_ownership::try_detach_dir_locked(
                    &self.checkout_lifecycle,
                    &self.store,
                    Some(&ws.id),
                    None,
                    &dir,
                    "workspace.retire",
                )
                .await
            {
                detached_dirs.push(trash_dir);
            }
        }
        let id = ws.id.clone();
        let removal = async move {
            let _fence = fence;
            if let Some(trash) = trash {
                let _ =
                    tokio::task::spawn_blocking(move || cleanup_detached_worktree(&trash)).await;
            }
            for dir in detached_dirs {
                let result = tokio::task::spawn_blocking(move || {
                    intent_git::fs_remove::remove_dir_all_parallel(&dir)
                })
                .await;
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => tracing::warn!(
                        workspace = %id.as_str(),
                        error = %e,
                        "workspace.retire: failed to remove workspace directory"
                    ),
                    Err(e) => tracing::warn!(
                        workspace = %id.as_str(),
                        error = %e,
                        "workspace.retire: workspace-dir removal task failed"
                    ),
                }
            }
        };
        if self.store_tasks.spawn_draining(removal).is_none() {
            tracing::warn!(
                workspace = %ws.id.as_str(),
                "workspace.retire: daemon writer admission closed; folder sweep skipped"
            );
        }
    }
}

/// Canonical containment of `path` in the managed `root`: `Some(resolved)`
/// when `path` is absolute, has no `..` component, and — after resolving
/// symlinks in its nearest existing ancestor (a missing checkout is judged
/// by the folder that would hold it) — lies strictly inside the canonical
/// `root`. A dangling symlink on the path, an unreadable root, or any escape
/// yields `None`. Lexical `starts_with` is not enough: `<root>/../x` and a
/// symlinked `<root>/<id>` both pass it while pointing outside the root.
pub(crate) fn resolve_within_root(
    path: &std::path::Path,
    root: &std::path::Path,
) -> Option<PathBuf> {
    use std::path::Component;
    if !path.is_absolute()
        || path
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
    {
        return None;
    }
    let root = intent_core::canonicalize(root).ok()?;
    let mut existing = path;
    let mut missing = Vec::new();
    // `symlink_metadata`: a dangling symlink counts as present, so its
    // canonicalization below fails closed instead of being treated as a
    // plain missing component.
    while existing.symlink_metadata().is_err() {
        missing.push(existing.file_name()?);
        existing = existing.parent()?;
    }
    let mut resolved = intent_core::canonicalize(existing).ok()?;
    for name in missing.into_iter().rev() {
        resolved.push(name);
    }
    intent_core::strip_canonical_prefix(&resolved, &root)
        .is_some_and(|rel| !rel.as_os_str().is_empty())
        .then_some(resolved)
}

/// Retire is only for daemon-owned checkouts — linked worktrees and
/// standalone `cow` / `direct` clones (whose ownership and work gate are
/// checked separately: [`Services::require_owned_worktree`],
/// [`Services::refuse_standalone_work`]). Plain-folder workspaces (the
/// folder is the user's, §5.1 "Plain-folder workspaces" — checked first,
/// from the persisted flag, whatever else the row holds), `skipIsolation`
/// workspaces (the folder is the user's repository), remote workspaces and
/// checkout-less rows are refused with [`Error::RetireUnsupported`] before
/// anything changes. The automatic purge skips every refused workspace.
pub(crate) fn retire_supported(ws: &Workspace) -> Result<()> {
    if ws.plain_folder {
        return Err(Error::RetireUnsupported {
            workspace_id: ws.id.as_str().to_string(),
            checkout_mode: None,
            plain_folder: true,
        });
    }
    let refuse = |checkout_mode: Option<intent_core::CheckoutMode>| {
        Err(Error::RetireUnsupported {
            workspace_id: ws.id.as_str().to_string(),
            checkout_mode,
            plain_folder: false,
        })
    };
    if ws.is_remote {
        return refuse(None);
    }
    if ws.skip_worktree
        || ws.worktree_path.as_deref().is_none_or(str::is_empty)
        || ws.repository_path.as_deref().is_none_or(str::is_empty)
    {
        return refuse(None);
    }
    Ok(())
}

/// Whether `ws` is a standalone checkout (`cow` / `direct`): the folder is
/// its own repository, not a linked worktree of a source repository.
pub(crate) fn is_standalone_checkout(ws: &Workspace) -> bool {
    matches!(
        ws.checkout_mode,
        Some(intent_core::CheckoutMode::Cow | intent_core::CheckoutMode::Direct)
    )
}

/// The repository cache a standalone checkout at `wt`
/// (`<root>/<id>/<slug>`) was hydrated from: `<root>/.repo-cache/<owner>/<name>`
/// from the row's repository owner and name, when that cache is a present
/// repository. `None` without a usable owner / name or cache.
fn standalone_revive_cache(ws: &Workspace, wt: &Path) -> Option<PathBuf> {
    let (cache_root, owner, name) = standalone_revive_slot(ws, wt)?;
    let cache = intent_git::repo_cache::cache_path_for(&cache_root, &owner, &name);
    cache.join(".git").exists().then_some(cache)
}

/// `(cache_root, owner, name)` of the cache slot a standalone checkout at
/// `wt` was hydrated from, from the row's repository owner and name.
fn standalone_revive_slot(ws: &Workspace, wt: &Path) -> Option<(PathBuf, String, String)> {
    let segment = |s: Option<&str>| {
        s.filter(|s| !s.is_empty() && *s != "." && *s != ".." && !s.contains(['/', '\\']))
            .map(str::to_string)
    };
    let owner = segment(ws.repository_owner.as_deref())?;
    let name = segment(ws.repository_name.as_deref())?;
    let root = wt.parent()?.parent()?;
    Some((intent_git::repo_cache::cache_root_for(root), owner, name))
}

/// Whether `ws` is due for automatic retire at `cutoff`: archived, not
/// retired, with a readable `archivedAt` strictly before `cutoff`.
pub(crate) fn auto_retire_due(ws: &Workspace, cutoff: time::OffsetDateTime) -> bool {
    ws.archived
        && !ws.is_retired()
        && ws
            .archived_at
            .as_deref()
            .and_then(|stamp| {
                time::OffsetDateTime::parse(stamp, &time::format_description::well_known::Rfc3339)
                    .ok()
            })
            .is_some_and(|at| at < cutoff)
}

/// The [`Error::WorkspaceRetired`] refusal for `workspace_id`.
#[expect(
    clippy::must_use_candidate,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn retired_error(workspace_id: &WorkspaceId) -> Error {
    Error::WorkspaceRetired {
        workspace_id: workspace_id.as_str().to_string(),
    }
}
