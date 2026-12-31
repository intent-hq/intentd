//! Which router methods may write through the request role (stateless
//! replicas, stage C). See `docs/ARCHITECTURE.md` (monorepo), "Owner work
//! vs request writes".
//!
//! Every router method has exactly one [`RequestLabel`] in
//! [`REQUEST_WRITE_LABELS`] (enforced at compile time and by the test below,
//! like the retired-workspace gate), so a new method is owner-only until
//! someone labels it. When the switch is on ([`enable_request_write_scope`],
//! set once at orchestrator start from `INTENTD_SERVER_REQUEST_WRITES`),
//! the router dispatches a [`RequestLabel::RequestSafe`] method inside a
//! request-write scope (`intent_core::request_scope`): its store writes
//! take the request fence and owner-only store work refuses it. Off (the
//! default), nothing changes.

use std::sync::atomic::{AtomicBool, Ordering};

use intent_core::request_scope::ScopeLog;

/// What a router method may write, for the request role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestLabel {
    /// Every write it makes goes through gates that hold across processes:
    /// it opens no owner-only store write, and it neither hands work to nor
    /// touches a process-local gate. Only with a passing fixture in the
    /// orchestrator's `request_write_scope` test.
    RequestSafe,
    /// It touches processes, disk, PTYs, the agent runtime, in-memory
    /// queues or waiters, the MCP hub or owner-only store rows; or it is not
    /// proven yet. The default.
    OwnerOnly,
    /// The request opens no store write transaction and reaches no
    /// owner-only store work (every one is run by the orchestrator's
    /// `read_only_methods_open_no_write`). Work it hands to the owner (a
    /// detached task, a durable event) and the process-local state it reads
    /// are pinned there. Not "replica-safe": many replies read live state
    /// that only the owner process has.
    ReadOnly,
}

use RequestLabel::{OwnerOnly, ReadOnly, RequestSafe};

/// Every router method's label, in [`crate::catalog::ROUTER_METHODS`] order.
pub(crate) const REQUEST_WRITE_LABELS: &[(&str, RequestLabel)] = &[
    ("accept-changes.addRemote", OwnerOnly),
    ("accept-changes.execute", OwnerOnly),
    ("accept-changes.getStatus", ReadOnly),
    ("accept-changes.mergePR", OwnerOnly),
    ("accept-changes.prepare", OwnerOnly),
    ("accept-changes.reconcile", OwnerOnly),
    ("accept-changes.release", OwnerOnly),
    ("agent.appendMessage", OwnerOnly),
    ("agent.cancelDelete", OwnerOnly),
    ("agent.cancelSubscriptions", OwnerOnly),
    ("agent.compact", OwnerOnly),
    ("agent.completeOnce", OwnerOnly),
    ("agent.create", OwnerOnly),
    ("agent.delegate", OwnerOnly),
    ("agent.delete", OwnerOnly),
    ("agent.diagnostics", ReadOnly),
    ("agent.dismissQuestions", OwnerOnly),
    ("agent.editAndRegenerate", OwnerOnly),
    ("agent.editQueuedMessage", OwnerOnly),
    ("agent.enhancePrompt", OwnerOnly),
    ("agent.get", ReadOnly),
    ("agent.getCondensedGroup", ReadOnly),
    ("agent.getCondensedTimeline", ReadOnly),
    ("agent.getConversation", ReadOnly),
    ("agent.getCreationPreferences", ReadOnly),
    ("agent.getMessageBlock", ReadOnly),
    ("agent.getModels", OwnerOnly),
    ("agent.getQueue", OwnerOnly),
    ("agent.getSession", ReadOnly),
    ("agent.getSessionStats", ReadOnly),
    ("agent.getSubscriptions", ReadOnly),
    ("agent.handOff", OwnerOnly),
    ("agent.importSession", OwnerOnly),
    ("agent.importableSessions.list", ReadOnly),
    ("agent.list", ReadOnly),
    ("agent.listActive", ReadOnly),
    ("agent.listInterrupted", ReadOnly),
    ("agent.listUserMessages", ReadOnly),
    // A guarded single-key write of the seen marker (compare-and-set on the
    // marker it read), then the guarded workspace unread settle
    // (`settle_workspace_unread_after_seen`). Its `agent:updated` goes
    // through the accepted event writer after the commit, so two processes'
    // markers may reach the log out of commit order (stage D: append it in
    // the write, as `edit_agent_session_metadata` does).
    ("agent.markSeen", RequestSafe),
    ("agent.memoryUsage", ReadOnly),
    ("agent.pendingPermissions", ReadOnly),
    ("agent.queueMessage", OwnerOnly),
    ("agent.removeQueuedMessage", OwnerOnly),
    ("agent.rename", OwnerOnly),
    ("agent.replaceMessages", OwnerOnly),
    ("agent.reportToParent", OwnerOnly),
    ("agent.resolveInterrupted", OwnerOnly),
    ("agent.resolveProposal", OwnerOnly),
    ("agent.resolveRpcProposal", OwnerOnly),
    ("agent.respondPermission", OwnerOnly),
    ("agent.restore", OwnerOnly),
    ("agent.retire", OwnerOnly),
    ("agent.retry", OwnerOnly),
    ("agent.retrySetup", OwnerOnly),
    ("agent.rpcMethods", ReadOnly),
    ("agent.sendMessage", OwnerOnly),
    ("agent.sendQueuedMessageNow", OwnerOnly),
    ("agent.sendQueuedMessagesNow", OwnerOnly),
    ("agent.sendToTask", OwnerOnly),
    ("agent.setGoal", OwnerOnly),
    ("agent.setModel", OwnerOnly),
    ("agent.stop", OwnerOnly),
    ("agent.subscribe", OwnerOnly),
    ("agent.summary", ReadOnly),
    ("agent.unsubscribe", OwnerOnly),
    ("agent.update", OwnerOnly),
    ("agent.wakeOrCreate", OwnerOnly),
    ("agent.workers.list", ReadOnly),
    ("agent.workers.stop", OwnerOnly),
    ("app.approve", OwnerOnly),
    ("app.audit.list", ReadOnly),
    ("app.complete", OwnerOnly),
    ("app.exec.run", OwnerOnly),
    ("app.fs.delete", OwnerOnly),
    // The privileged app reads (fs list, read and stat, secrets list) write
    // an audit row per call, allowed or denied (`app_privileged_call`).
    ("app.fs.list", OwnerOnly),
    ("app.fs.mkdir", OwnerOnly),
    ("app.fs.read", OwnerOnly),
    ("app.fs.stat", OwnerOnly),
    ("app.fs.write", OwnerOnly),
    ("app.get", ReadOnly),
    ("app.install", OwnerOnly),
    ("app.list", ReadOnly),
    ("app.models.list", OwnerOnly),
    ("app.network.fetch", OwnerOnly),
    ("app.notify", OwnerOnly),
    ("app.pendingPermissions", ReadOnly),
    ("app.readBundle", OwnerOnly),
    ("app.respondPermission", OwnerOnly),
    ("app.revoke", OwnerOnly),
    ("app.secrets.dismiss", OwnerOnly),
    ("app.secrets.forget", OwnerOnly),
    ("app.secrets.list", OwnerOnly),
    ("app.secrets.provide", OwnerOnly),
    ("app.secrets.request", OwnerOnly),
    ("app.session.close", OwnerOnly),
    ("app.session.grantPath", OwnerOnly),
    ("app.session.open", OwnerOnly),
    // delete and set: one store write each, by the app's own session. The
    // session table and the storage gate are read through the accepted
    // `app_session` gate (the session is bound to the connection the call
    // arrives on); the write itself refuses an app that is no longer
    // installed, so an uninstall in another process cannot be outrun.
    ("app.storage.delete", RequestSafe),
    ("app.storage.get", ReadOnly),
    ("app.storage.list", ReadOnly),
    ("app.storage.set", RequestSafe),
    ("app.uninstall", OwnerOnly),
    ("app.workspaces.get", OwnerOnly),
    ("app.workspaces.list", OwnerOnly),
    ("client.list", ReadOnly),
    ("cloudMachines.configure", OwnerOnly),
    ("cloudMachines.kill", OwnerOnly),
    ("cloudMachines.list", ReadOnly),
    ("cloudMachines.pause", OwnerOnly),
    ("cloudMachines.remove", OwnerOnly),
    ("comment.add", RequestSafe),
    ("comment.delete", RequestSafe),
    ("comment.getThread", ReadOnly),
    ("comment.list", ReadOnly),
    ("comment.resolveThread", RequestSafe),
    ("comment.respond", RequestSafe),
    ("crossWorkspace.listNotes", ReadOnly),
    ("crossWorkspace.listSiblings", ReadOnly),
    ("crossWorkspace.readNote", ReadOnly),
    ("debug.sampleStacks", OwnerOnly),
    ("desktop.getState", OwnerOnly),
    ("desktop.pushFrame", OwnerOnly),
    ("desktop.respondPermission", OwnerOnly),
    ("desktop.revoke", OwnerOnly),
    ("desktop.setPermission", OwnerOnly),
    ("discussion.conversations", ReadOnly),
    // delete, react and rename: one store write each, with the authority checks
    // inside it (react reads the immutable conversation kind first). Their
    // events are transient (no durable log to replay), so on a replica they
    // reach only that process's subscribers until stage D's fabric
    // (`event_fanout` in ACCEPTED_OWNER_LOCAL).
    ("discussion.delete", RequestSafe),
    ("discussion.list", ReadOnly),
    ("discussion.react", RequestSafe),
    ("discussion.recipients", ReadOnly),
    ("discussion.rename", RequestSafe),
    // retryAgent and stopAgent stay owner work: they run in a delivery task
    // under this process's control and queue gates, and a stop drops queued
    // entries from its agent queues (`request_write_scope.rs`,
    // `discussion_agent_controls_stay_owner_work`).
    ("discussion.retryAgent", OwnerOnly),
    // Starts agent turns.
    ("discussion.send", OwnerOnly),
    ("discussion.stopAgent", OwnerOnly),
    ("event.agentActivity", ReadOnly),
    ("event.query", ReadOnly),
    ("event.workspaceSummary", ReadOnly),
    ("executor.invite.create", OwnerOnly),
    ("executor.list", ReadOnly),
    ("executor.mint", OwnerOnly),
    ("executor.revoke", OwnerOnly),
    ("file-tracking.getAgentLocks", ReadOnly),
    ("file-tracking.getChanges", ReadOnly),
    ("file-tracking.loadCommits", ReadOnly),
    ("file-tracking.stage", OwnerOnly),
    ("file-tracking.unstage", OwnerOnly),
    ("file.attachmentUpload.abort", OwnerOnly),
    ("file.attachmentUpload.begin", OwnerOnly),
    ("file.attachmentUpload.chunk", OwnerOnly),
    ("file.attachmentUpload.commit", OwnerOnly),
    ("file.delete", OwnerOnly),
    ("file.exists", ReadOnly),
    ("file.getAttachmentInfo", ReadOnly),
    ("file.list", ReadOnly),
    ("file.mkdir", OwnerOnly),
    ("file.placeAttachment", OwnerOnly),
    ("file.read", ReadOnly),
    ("file.readChunk", ReadOnly),
    ("file.rename", OwnerOnly),
    ("file.stat", ReadOnly),
    ("file.tree", ReadOnly),
    ("file.write", OwnerOnly),
    ("git.agentCommit", OwnerOnly),
    ("git.branchDiff", ReadOnly),
    ("git.branchStatus", ReadOnly),
    ("git.changes", ReadOnly),
    ("git.checkMergeConflicts", ReadOnly),
    ("git.checkoutBranch", OwnerOnly),
    ("git.clone", OwnerOnly),
    ("git.commitDetails", ReadOnly),
    ("git.commits", ReadOnly),
    ("git.createBranch", OwnerOnly),
    ("git.diffs", ReadOnly),
    ("git.discard", OwnerOnly),
    ("git.fetch", OwnerOnly),
    ("git.getBranches", ReadOnly),
    ("git.getConfig", ReadOnly),
    ("git.getRemoteUrl", ReadOnly),
    ("git.numstat", ReadOnly),
    ("git.pull", OwnerOnly),
    ("git.push", OwnerOnly),
    ("git.removeLockFile", OwnerOnly),
    ("git.renameBranch", OwnerOnly),
    ("git.showFile", ReadOnly),
    ("git.showFileChunk", ReadOnly),
    ("git.stage", OwnerOnly),
    ("git.stageHunk", OwnerOnly),
    ("git.status", ReadOnly),
    ("git.unstage", OwnerOnly),
    ("git.unstageHunk", OwnerOnly),
    ("gitRoot.list", ReadOnly),
    ("github.authStatus", ReadOnly),
    ("github.branches.list", OwnerOnly),
    ("github.branches.listCached", ReadOnly),
    ("github.cancelAuth", OwnerOnly),
    ("github.connect", OwnerOnly),
    ("github.getReviewThreads", ReadOnly),
    ("github.getUser", ReadOnly),
    ("github.identityProof.create", OwnerOnly),
    ("github.identityProof.delete", OwnerOnly),
    ("github.issues.get", ReadOnly),
    ("github.issues.list", ReadOnly),
    ("github.issues.search", ReadOnly),
    ("github.listReviewComments", ReadOnly),
    ("github.pulls.checks", ReadOnly),
    ("github.pulls.create", OwnerOnly),
    ("github.pulls.files", ReadOnly),
    ("github.pulls.get", ReadOnly),
    ("github.pulls.list", ReadOnly),
    ("github.pulls.merge", OwnerOnly),
    ("github.pulls.reviews", ReadOnly),
    ("github.pulls.search", ReadOnly),
    ("github.pulls.updateBranch", OwnerOnly),
    ("github.relatedRepos.list", ReadOnly),
    ("github.replyReviewComment", OwnerOnly),
    ("github.repoConfig.get", ReadOnly),
    ("github.repos.create", OwnerOnly),
    ("github.repos.get", ReadOnly),
    ("github.repos.list", ReadOnly),
    ("github.repos.owners", ReadOnly),
    ("github.repos.search", ReadOnly),
    ("github.resolveThread", OwnerOnly),
    ("github.revoke", OwnerOnly),
    ("github.unresolveThread", OwnerOnly),
    ("github.users.search", ReadOnly),
    // A guarded write that deletes the hook's job row, then stops this
    // process's run in flight and wakes the owning agent: agent runtime.
    ("hook.cancel", OwnerOnly),
    ("hook.list", ReadOnly),
    ("hook.runNow", OwnerOnly),
    ("host.executionContext", ReadOnly),
    ("host.invite.list", ReadOnly),
    // One store write on a daemon-global row; the join re-checks
    // `revoked_at` inside its own write under the tenant writer lock.
    ("host.invite.revoke", RequestSafe),
    ("host.invite.searchAccounts", ReadOnly),
    ("host.members.list", ReadOnly),
    ("host.members.remove", OwnerOnly),
    ("identity.authStatus", ReadOnly),
    ("identity.cancelAuth", OwnerOnly),
    ("identity.connect", OwnerOnly),
    ("identity.getUser", ReadOnly),
    ("identity.revoke", OwnerOnly),
    ("identity.select", OwnerOnly),
    ("input.autocomplete", OwnerOnly),
    ("linear.authStatus", ReadOnly),
    ("linear.createIssue", OwnerOnly),
    ("linear.getIssue", ReadOnly),
    ("linear.listIssues", ReadOnly),
    ("linear.listLabels", ReadOnly),
    ("linear.listProjects", ReadOnly),
    ("linear.listTeams", ReadOnly),
    ("linear.listWorkflowStates", ReadOnly),
    ("linear.searchIssues", ReadOnly),
    ("linear.updateIssue", OwnerOnly),
    ("linear.viewer", ReadOnly),
    ("mcp.elicitation.list", ReadOnly),
    ("mcp.elicitation.respond", OwnerOnly),
    ("mcp.events.cancel", OwnerOnly),
    ("mcp.events.list", ReadOnly),
    ("mcp.oauth.delete", OwnerOnly),
    ("mcp.oauth.get", ReadOnly),
    ("mcp.oauth.list", ReadOnly),
    ("mcp.oauth.set", OwnerOnly),
    ("mcp.servers.create", OwnerOnly),
    ("mcp.servers.delete", OwnerOnly),
    ("mcp.servers.getStatus", ReadOnly),
    ("mcp.servers.list", ReadOnly),
    ("mcp.servers.restart", OwnerOnly),
    ("mcp.servers.toggle", OwnerOnly),
    ("mcp.servers.update", OwnerOnly),
    ("mcp.testConnection", OwnerOnly),
    ("media.mintTicket", ReadOnly),
    ("metrics.getAgentStats", ReadOnly),
    ("models.list", OwnerOnly),
    ("note.add", RequestSafe),
    ("note.create", RequestSafe),
    ("note.delete", RequestSafe),
    ("note.edit", RequestSafe),
    ("note.editLines", RequestSafe),
    ("note.get", ReadOnly),
    ("note.getVersion", ReadOnly),
    ("note.lineAttribution.computeNow", RequestSafe),
    ("note.lineAttribution.load", ReadOnly),
    // Seeds the default spec on first read (insert-if-absent, so a
    // concurrent seeder in another process is a no-op).
    ("note.list", RequestSafe),
    ("note.listTasks", ReadOnly),
    ("note.listVersions", ReadOnly),
    ("note.move", RequestSafe),
    ("note.readAsset", ReadOnly),
    ("note.readAssetChunk", ReadOnly),
    ("note.restoreVersion", RequestSafe),
    // Writes the asset file under this daemon's assets root; no store write.
    ("note.saveAsset", OwnerOnly),
    ("note.setContent", RequestSafe),
    ("note.update", RequestSafe),
    ("note.updateMetadata", RequestSafe),
    ("plugin.install", OwnerOnly),
    ("plugin.list", ReadOnly),
    ("plugin.toggle", OwnerOnly),
    ("plugin.uninstall", OwnerOnly),
    ("plugin.update", OwnerOnly),
    ("pr.refresh", OwnerOnly),
    // The state write is a guarded CAS, but the cancel drops this process's
    // catch-up marker and queued wake and wakes the owning agent.
    ("prMonitor.cancel", OwnerOnly),
    ("prMonitor.flush", OwnerOnly),
    ("prMonitor.list", ReadOnly),
    ("presence.snapshot", ReadOnly),
    ("primitive.addAgentAction", RequestSafe),
    ("primitive.addCli", RequestSafe),
    ("primitive.addPatch", RequestSafe),
    ("primitive.addReference", RequestSafe),
    ("principal.list", ReadOnly),
    ("principal.me", ReadOnly),
    ("principal.revokeSelf", OwnerOnly),
    ("providers.authFlow.cancel", OwnerOnly),
    ("providers.authFlow.deliverCallback", OwnerOnly),
    ("providers.authFlow.start", OwnerOnly),
    ("providers.authFlow.status", ReadOnly),
    ("providers.authFlow.submitCode", OwnerOnly),
    ("providers.catalog", ReadOnly),
    ("providers.profiles.create", OwnerOnly),
    ("providers.profiles.delete", OwnerOnly),
    ("providers.profiles.list", ReadOnly),
    ("providers.profiles.reorder", OwnerOnly),
    ("providers.profiles.update", OwnerOnly),
    ("providers.profiles.updateDefault", OwnerOnly),
    // createLink and revokeLink rewrite a process-cached state blob in the
    // secret store and kick this process's relay publisher.
    ("push.createLink", OwnerOnly),
    ("push.revokeLink", OwnerOnly),
    ("push.status", ReadOnly),
    ("remoteLinkTraffic.snapshot", ReadOnly),
    ("remoteLinkTraffic.start", OwnerOnly),
    ("remoteLinkTraffic.stop", OwnerOnly),
    ("remoteMachines.add", OwnerOnly),
    ("remoteMachines.backendInfo", ReadOnly),
    ("remoteMachines.claim", OwnerOnly),
    ("remoteMachines.list", ReadOnly),
    ("remoteMachines.models", OwnerOnly),
    ("remoteMachines.order", OwnerOnly),
    ("remoteMachines.refresh", OwnerOnly),
    ("remoteMachines.remove", OwnerOnly),
    ("remoteMachines.setOrder", OwnerOnly),
    ("remoteMachines.setRole", OwnerOnly),
    ("remoteMachines.setStrategy", OwnerOnly),
    ("remoteMachines.transferExport", OwnerOnly),
    ("remoteMachines.transferImport", OwnerOnly),
    ("repo.list", ReadOnly),
    ("repo.remove", OwnerOnly),
    ("repo.warmCache", OwnerOnly),
    ("repoConfig.ensureDir", OwnerOnly),
    ("repoConfig.get", ReadOnly),
    ("repoConfig.has", ReadOnly),
    ("repoConfig.save", OwnerOnly),
    ("rules.get", ReadOnly),
    ("rules.list", ReadOnly),
    ("rules.update", OwnerOnly),
    ("savedHosts.exportSecrets", OwnerOnly),
    ("savedHosts.list", OwnerOnly),
    ("savedHosts.remove", OwnerOnly),
    ("savedHosts.upsert", OwnerOnly),
    ("script.archive", OwnerOnly),
    ("script.create", OwnerOnly),
    ("script.get", ReadOnly),
    ("script.list", ReadOnly),
    ("script.output", ReadOnly),
    ("script.remove", OwnerOnly),
    ("script.restart", OwnerOnly),
    ("script.restore", OwnerOnly),
    ("script.run", OwnerOnly),
    ("script.start", OwnerOnly),
    ("script.status", ReadOnly),
    ("script.stop", OwnerOnly),
    ("scriptMonitor.cancel", OwnerOnly),
    ("scriptMonitor.cancelRun", OwnerOnly),
    ("scriptMonitor.get", ReadOnly),
    ("scriptMonitor.list", ReadOnly),
    ("search.cancel", OwnerOnly),
    ("search.codebase", OwnerOnly),
    ("search.events", OwnerOnly),
    ("search.fileNames", OwnerOnly),
    ("search.inFiles", OwnerOnly),
    ("search.messages", OwnerOnly),
    ("search.notes", OwnerOnly),
    ("secret.dismiss", OwnerOnly),
    ("secret.forget", OwnerOnly),
    ("secret.list", ReadOnly),
    ("secret.provide", OwnerOnly),
    ("sentry.assignIssue", OwnerOnly),
    ("sentry.authStatus", ReadOnly),
    ("sentry.getIssue", ReadOnly),
    ("sentry.ignoreIssue", OwnerOnly),
    ("sentry.listIssues", ReadOnly),
    ("sentry.listProjects", ReadOnly),
    ("sentry.resolveIssue", OwnerOnly),
    ("sentry.searchIssues", ReadOnly),
    ("settings.get", ReadOnly),
    ("settings.list", ReadOnly),
    // reset and update stay owner work: the mutation runs in this process's
    // settings task and worker, under its revision and secret gates, through
    // its registry and event revision counter, with runtime hooks
    // (`request_write_scope.rs`, `settings_writes_stay_owner_work`).
    ("settings.reset", OwnerOnly),
    ("settings.update", OwnerOnly),
    ("skill.list", ReadOnly),
    ("skill.read", ReadOnly),
    ("sourceControl.authStatus", ReadOnly),
    ("sourceControl.cancelAuth", OwnerOnly),
    ("sourceControl.checkout.branches", OwnerOnly),
    ("sourceControl.checkout.capture", OwnerOnly),
    ("sourceControl.checkout.createProject", OwnerOnly),
    ("sourceControl.checkout.namespaces", OwnerOnly),
    ("sourceControl.checkout.project", OwnerOnly),
    ("sourceControl.checkout.projects", OwnerOnly),
    ("sourceControl.checkout.release", OwnerOnly),
    ("sourceControl.checkout.repoConfig", OwnerOnly),
    ("sourceControl.checkout.warm", OwnerOnly),
    ("sourceControl.connect", OwnerOnly),
    ("sourceControl.getUser", ReadOnly),
    ("sourceControl.gitlab.childGit.get", ReadOnly),
    ("sourceControl.gitlab.childGit.set", OwnerOnly),
    ("sourceControl.identityProof.create", OwnerOnly),
    ("sourceControl.identityProof.delete", OwnerOnly),
    ("sourceControl.read.capture", OwnerOnly),
    ("sourceControl.read.captureScoped", OwnerOnly),
    ("sourceControl.read.detail", OwnerOnly),
    ("sourceControl.read.detailScoped", OwnerOnly),
    ("sourceControl.read.discussions", OwnerOnly),
    ("sourceControl.read.list", ReadOnly),
    ("sourceControl.read.release", OwnerOnly),
    ("sourceControl.read.releaseScoped", OwnerOnly),
    ("sourceControl.read.resolveKnownRepository", OwnerOnly),
    ("sourceControl.revoke", OwnerOnly),
    ("specialist.create", OwnerOnly),
    ("specialist.delete", OwnerOnly),
    ("specialist.edit", OwnerOnly),
    ("specialist.get", ReadOnly),
    ("specialist.list", ReadOnly),
    ("stats.getRateHistory", ReadOnly),
    ("stats.getUsage", ReadOnly),
    ("storage.delete", OwnerOnly),
    ("storage.runCleanup", OwnerOnly),
    ("storage.scan", OwnerOnly),
    ("storage.status", ReadOnly),
    ("system.capabilities", ReadOnly),
    ("task.assignAgent", RequestSafe),
    ("task.convertBlocks", RequestSafe),
    ("task.createPrerequisite", RequestSafe),
    ("task.get", ReadOnly),
    ("task.getMyTask", ReadOnly),
    ("task.linkAgent", RequestSafe),
    ("task.list", ReadOnly),
    ("task.listAgentLinks", ReadOnly),
    ("task.markAsTask", RequestSafe),
    ("task.removeAgentFromAllTasks", RequestSafe),
    ("task.setRelations", RequestSafe),
    ("task.unlinkAgent", RequestSafe),
    ("task.update", RequestSafe),
    ("task.updateNoteStatus", RequestSafe),
    ("task.updateStatus", RequestSafe),
    ("terminal.create", OwnerOnly),
    ("terminal.getBuffer", ReadOnly),
    ("terminal.kill", OwnerOnly),
    ("terminal.list", ReadOnly),
    ("terminal.readOutput", ReadOnly),
    ("terminal.resize", OwnerOnly),
    ("terminal.targets", ReadOnly),
    ("terminal.write", OwnerOnly),
    ("unsloth.status", ReadOnly),
    ("unsloth.stop", OwnerOnly),
    ("voice.getWorkspaceVocabulary", ReadOnly),
    ("voice.transcribe", OwnerOnly),
    ("voice.whisperModels.delete", OwnerOnly),
    ("voice.whisperModels.download", OwnerOnly),
    ("voice.whisperModels.list", OwnerOnly),
    ("workspace.archive", OwnerOnly),
    ("workspace.cancelDelete", OwnerOnly),
    ("workspace.cleanup", OwnerOnly),
    ("workspace.create", OwnerOnly),
    ("workspace.delete", OwnerOnly),
    ("workspace.detectProjectType", ReadOnly),
    ("workspace.diskUsage", ReadOnly),
    ("workspace.dismissAttention", RequestSafe),
    ("workspace.export.abort", OwnerOnly),
    ("workspace.export.finalize", OwnerOnly),
    ("workspace.export.read", ReadOnly),
    ("workspace.export.start", OwnerOnly),
    ("workspace.findByPullRequest", ReadOnly),
    ("workspace.findRepositories", OwnerOnly),
    ("workspace.generateSetupScript", OwnerOnly),
    ("workspace.get", ReadOnly),
    ("workspace.getAutoCommit", ReadOnly),
    ("workspace.getContext", ReadOnly),
    ("workspace.getPrimaryClient", OwnerOnly),
    ("workspace.getSetupScript", ReadOnly),
    ("workspace.getTokenUsage", OwnerOnly),
    ("workspace.getUiContext", ReadOnly),
    ("workspace.import.abort", OwnerOnly),
    ("workspace.import.begin", OwnerOnly),
    ("workspace.import.chunk", OwnerOnly),
    ("workspace.import.commit", OwnerOnly),
    ("workspace.initializeRepository", OwnerOnly),
    ("workspace.invite.list", ReadOnly),
    ("workspace.invite.revoke", RequestSafe),
    ("workspace.list", ReadOnly),
    ("workspace.listPullRequests", ReadOnly),
    ("workspace.localChanges", ReadOnly),
    ("workspace.markSeen", RequestSafe),
    ("workspace.members.add", RequestSafe),
    // leave and remove stay owner work: they fence this process's
    // instruction admission and purge the removed collaborator's queued
    // instructions from its agent queues. The drain now re-checks workspace
    // membership (`discard_revoked_instructions`); relabelling still needs
    // the fixtures (`request_write_scope.rs`,
    // `member_removal_purges_owner_local_queues`).
    ("workspace.members.leave", OwnerOnly),
    ("workspace.members.list", ReadOnly),
    ("workspace.members.remove", OwnerOnly),
    ("workspace.members.setRole", RequestSafe),
    ("workspace.repositoryContext", OwnerOnly),
    ("workspace.repositoryContext.capture", OwnerOnly),
    ("workspace.repositoryContext.release", OwnerOnly),
    ("workspace.repositorySelection.capture", OwnerOnly),
    ("workspace.repositorySelection.reconcile", OwnerOnly),
    ("workspace.repositorySelection.release", OwnerOnly),
    ("workspace.repositorySelection.reset", OwnerOnly),
    ("workspace.repositorySelection.save", OwnerOnly),
    ("workspace.restore", OwnerOnly),
    ("workspace.retire", OwnerOnly),
    ("workspace.saveSetupScript", OwnerOnly),
    ("workspace.setAutoCommit", RequestSafe),
    ("workspace.setHome", OwnerOnly),
    ("workspace.setPrimaryClient", OwnerOnly),
    ("workspace.transfer.plan", ReadOnly),
    ("workspace.unarchive", OwnerOnly),
    ("workspace.update", RequestSafe),
    ("workspace.updateContext", RequestSafe),
    ("workspace.updateUiContext", RequestSafe),
];

/// `method`'s label in `const` contexts; `None` for a name the router does not serve.
#[must_use]
pub(crate) const fn const_label(method: &str) -> Option<RequestLabel> {
    match crate::policy_assert::find_sorted_pair(REQUEST_WRITE_LABELS, method) {
        Some(at) => Some(REQUEST_WRITE_LABELS[at].1),
        None => None,
    }
}

/// `method`'s label; `None` for a name the router does not serve.
#[must_use]
pub fn label(method: &str) -> Option<RequestLabel> {
    let method = crate::catalog::canonical_method(method);
    REQUEST_WRITE_LABELS
        .binary_search_by(|(name, _)| (*name).cmp(method))
        .ok()
        .map(|at| REQUEST_WRITE_LABELS[at].1)
}

/// The methods labelled `label`, in router order.
pub fn methods_labelled(label: RequestLabel) -> impl Iterator<Item = &'static str> {
    REQUEST_WRITE_LABELS
        .iter()
        .filter(move |(_, l)| *l == label)
        .map(|(name, _)| *name)
}

static REQUEST_WRITE_SCOPE: AtomicBool = AtomicBool::new(false);

/// Dispatch [`RequestLabel::RequestSafe`] methods inside a request-write
/// scope from now on, in this process. The orchestrator calls it once at
/// start when `INTENTD_SERVER_REQUEST_WRITES=1`; nothing turns it off.
pub fn enable_request_write_scope() {
    REQUEST_WRITE_SCOPE.store(true, Ordering::Relaxed);
}

/// Whether [`enable_request_write_scope`] was called in this process.
#[must_use]
pub fn request_write_scope_enabled() -> bool {
    REQUEST_WRITE_SCOPE.load(Ordering::Relaxed)
}

/// The `workspace.update` fields a request-safe call may carry (besides
/// `workspaceId`); a call with any other field dispatches as the owner. An
/// allow-list, so a new `WorkspaceUpdate` field is owner work until someone
/// adds it here with a fixture (`request_write_scope.rs` runs every one).
/// Left out on purpose: `archived` and `status` can flip the archive
/// lifecycle (the archive script and its in-process gates),
/// `repositoryPath` spawns the repository-owner backfill, and the path,
/// branch, setup and pull-request fields are not proven yet.
pub const REQUEST_SAFE_UPDATE_FIELDS: &[&str] = &[
    "title",
    "tags",
    "statusMessage",
    "statusImageAssetId",
    "label",
    "autoArchiveDisabled",
    "attention",
];

/// Whether a call of `method` with `params` is request-safe: its label is
/// [`RequestLabel::RequestSafe`] and, for `workspace.update`, it carries only
/// [`REQUEST_SAFE_UPDATE_FIELDS`].
#[must_use]
pub fn request_safe_call(
    method: &str,
    params: &serde_json::Map<String, serde_json::Value>,
) -> bool {
    let method = crate::catalog::canonical_method(method);
    label(method) == Some(RequestSafe)
        && (method != "workspace.update"
            || params.keys().all(|field| {
                field == "workspaceId" || REQUEST_SAFE_UPDATE_FIELDS.contains(&field.as_str())
            }))
}

/// The connection fast-path methods (outside the router) that are
/// request-safe writes: each writes only store rows through gates that hold
/// across processes (`drafts.*`: the anonymous connection's placeholder
/// `client` row and the draft row, an upsert or delete keyed by workspace,
/// agent and client; its `draft:changed` goes through the accepted event
/// bus). The orchestrator's `draft_writes_touch_only_shared_gates` drives
/// each through the fast path inside the scope. The connection runs them in
/// a request-write scope when the switch is on, as the router does its
/// request-safe methods, and always on a replica.
pub const REQUEST_SAFE_FAST_PATHS: &[&str] = &["drafts.clear", "drafts.set"];

/// The scope log a fast-path method runs under off a replica: `Some` only
/// when the switch is on and `method` is in [`REQUEST_SAFE_FAST_PATHS`].
pub(crate) fn fast_path_write_scope(method: &str) -> Option<ScopeLog> {
    (request_write_scope_enabled() && REQUEST_SAFE_FAST_PATHS.contains(&method))
        .then(ScopeLog::default)
}

/// The scope log to dispatch a call under: `Some` only when the switch is
/// on and the call is [`request_safe_call`].
pub(crate) fn request_write_scope(
    method: &str,
    params: &serde_json::Map<String, serde_json::Value>,
) -> Option<ScopeLog> {
    (request_write_scope_enabled() && request_safe_call(method, params)).then(ScopeLog::default)
}

/// Request-safe reads the retired gate leaves open: each writes only to self-heal.
const UNGATED_SELF_HEALING_READS: &[&str] = &[
    // Seeds the default spec when it is missing.
    "note.list",
];

/// Request-safe writes of rows no workspace owns, which the retired gate
/// therefore leaves open: a host invite, an app's own storage.
const DAEMON_GLOBAL_WRITES: &[&str] = &[
    "app.storage.delete",
    "app.storage.set",
    "host.invite.revoke",
];

const fn all_router_methods_labelled() -> bool {
    let mut i = 0;
    while i < crate::catalog::ROUTER_METHODS.len() {
        if const_label(crate::catalog::ROUTER_METHODS[i]).is_none() {
            return false;
        }
        i += 1;
    }
    true
}

const fn labels_agree_with_retired_gate() -> bool {
    use crate::policy_assert::contains_sorted;
    use crate::retired_gate::{RETIRED_EXEMPT_METHODS, RETIRED_GATED_METHODS};

    let mut i = 0;
    while i < REQUEST_WRITE_LABELS.len() {
        let (method, label) = REQUEST_WRITE_LABELS[i];
        match label {
            ReadOnly => {
                if contains_sorted(RETIRED_GATED_METHODS, method) {
                    return false;
                }
            }
            RequestSafe => {
                if !contains_sorted(RETIRED_GATED_METHODS, method)
                    && !contains_sorted(RETIRED_EXEMPT_METHODS, method)
                    && !contains_sorted(UNGATED_SELF_HEALING_READS, method)
                    && !contains_sorted(DAEMON_GLOBAL_WRITES, method)
                {
                    return false;
                }
            }
            OwnerOnly => {}
        }
        i += 1;
    }
    true
}

const _: () = {
    use crate::catalog::{FASTPATH_METHODS, ROUTER_METHODS};
    use crate::policy_assert::{
        all_pairs_in_sorted, is_strictly_sorted, is_strictly_sorted_pairs, is_subset_sorted,
        pairs_match_sorted,
    };

    assert!(
        is_strictly_sorted_pairs(REQUEST_WRITE_LABELS),
        "request_role.rs: REQUEST_WRITE_LABELS must be strictly sorted with no duplicates"
    );
    assert!(
        all_router_methods_labelled(),
        "request_role.rs: every catalog::ROUTER_METHODS entry must have a label in REQUEST_WRITE_LABELS"
    );
    assert!(
        all_pairs_in_sorted(REQUEST_WRITE_LABELS, ROUTER_METHODS),
        "request_role.rs: REQUEST_WRITE_LABELS contains a stale method not in catalog::ROUTER_METHODS"
    );
    assert!(
        pairs_match_sorted(REQUEST_WRITE_LABELS, ROUTER_METHODS),
        "request_role.rs: REQUEST_WRITE_LABELS must match catalog::ROUTER_METHODS in exact order"
    );
    assert!(
        is_strictly_sorted(UNGATED_SELF_HEALING_READS)
            && is_strictly_sorted(DAEMON_GLOBAL_WRITES)
            && is_subset_sorted(
                DAEMON_GLOBAL_WRITES,
                crate::retired_gate::RETIRED_UNGATED_METHODS,
            ),
        "request_role.rs: DAEMON_GLOBAL_WRITES must be sorted and ungated in retired_gate.rs"
    );
    assert!(
        labels_agree_with_retired_gate(),
        "request_role.rs: ReadOnly/RequestSafe labels disagree with retired_gate.rs"
    );
    assert!(
        is_strictly_sorted(REQUEST_SAFE_FAST_PATHS)
            && is_subset_sorted(REQUEST_SAFE_FAST_PATHS, FASTPATH_METHODS),
        "request_role.rs: REQUEST_SAFE_FAST_PATHS must be strictly sorted and in catalog::FASTPATH_METHODS"
    );
};

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use intent_core::{Workspace, WorkspaceApi, WorkspaceId};

    use super::*;
    use crate::retired_gate::{RETIRED_EXEMPT_METHODS, RETIRED_GATED_METHODS};

    /// Every router method has exactly one label, in router order, and no
    /// label names a method the router does not serve.
    #[test]
    fn every_router_method_has_one_request_label() {
        let labelled: Vec<&str> = REQUEST_WRITE_LABELS.iter().map(|(m, _)| *m).collect();
        let mut seen = HashSet::new();
        for m in &labelled {
            assert!(seen.insert(*m), "{m} is labelled more than once");
        }
        let router: HashSet<&str> = crate::catalog::ROUTER_METHODS.iter().copied().collect();
        let unlabelled: Vec<_> = router.difference(&seen).collect();
        assert!(
            unlabelled.is_empty(),
            "label these router methods in request_role.rs (OwnerOnly unless proven): \
             {unlabelled:?}"
        );
        let stale: Vec<_> = seen.difference(&router).collect();
        assert!(stale.is_empty(), "not router methods: {stale:?}");
        assert_eq!(
            labelled,
            crate::catalog::ROUTER_METHODS,
            "keep REQUEST_WRITE_LABELS in ROUTER_METHODS order (label() binary-searches it)"
        );
    }

    /// The labels agree with the retired-workspace gate's write list: a
    /// gated write is never read-only, and a request-safe method is a
    /// workspace write the gate knows (gated, or exempt bookkeeping).
    #[test]
    fn request_labels_agree_with_the_retired_gate() {
        for m in DAEMON_GLOBAL_WRITES {
            assert!(
                crate::retired_gate::RETIRED_UNGATED_METHODS.contains(m),
                "{m} is listed as a daemon-global write but the retired gate scopes it"
            );
        }
        for m in methods_labelled(ReadOnly) {
            assert!(
                !RETIRED_GATED_METHODS.contains(&m),
                "{m} is a retired-gated write, so it cannot be ReadOnly"
            );
        }
        for m in methods_labelled(RequestSafe) {
            assert!(
                RETIRED_GATED_METHODS.contains(&m)
                    || RETIRED_EXEMPT_METHODS.contains(&m)
                    || UNGATED_SELF_HEALING_READS.contains(&m)
                    || DAEMON_GLOBAL_WRITES.contains(&m),
                "{m} is RequestSafe but the retired gate does not list it as a write"
            );
        }
    }

    /// Records, per call, whether it ran inside a request-write scope.
    #[derive(Default)]
    struct ScopeProbe(std::sync::Mutex<Vec<(&'static str, bool)>>);

    impl ScopeProbe {
        fn seen(
            &self,
            method: &'static str,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Workspace>> {
            self.0
                .lock()
                .unwrap()
                .push((method, intent_core::request_scope::is_set()));
            Box::pin(async { Err(intent_core::Error::NotFound("probe".into())) })
        }

        fn take(&self) -> Vec<(&'static str, bool)> {
            std::mem::take(&mut *self.0.lock().unwrap())
        }
    }

    impl WorkspaceApi for ScopeProbe {
        fn update_workspace(
            &self,
            _: WorkspaceId,
            _: intent_core::WorkspaceUpdate,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Workspace>> {
            self.seen("workspace.update")
        }
        fn mark_seen(
            &self,
            _: WorkspaceId,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Workspace>> {
            self.seen("workspace.markSeen")
        }
        fn dismiss_attention(
            &self,
            _: WorkspaceId,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Workspace>> {
            self.seen("workspace.dismissAttention")
        }
        fn set_workspace_auto_commit(
            &self,
            _: WorkspaceId,
            _: bool,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<serde_json::Value>> {
            let seen = self.seen("workspace.setAutoCommit");
            Box::pin(async move { seen.await.map(|_| serde_json::Value::Null) })
        }
        fn get_workspace(
            &self,
            _: WorkspaceId,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Workspace>> {
            self.seen("workspace.get")
        }
    }

    const CALLS: [(&str, &str); 6] = [
        ("workspace.update", r#"{"title":"t"}"#),
        ("workspace.update", r#"{"archived":true}"#),
        ("workspace.markSeen", "{}"),
        ("workspace.dismissAttention", "{}"),
        ("workspace.setAutoCommit", r#"{"enabled":true}"#),
        ("workspace.get", "{}"),
    ];

    async fn run_calls(probe: &ScopeProbe) -> Vec<(&'static str, bool)> {
        for (method, extra) in CALLS {
            let mut params: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(extra).unwrap();
            params.insert("workspaceId".into(), "ws-1".into());
            let msg = serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
            })
            .to_string();
            crate::router::handle_message(probe, &msg).await;
        }
        probe.take()
    }

    /// The router dispatches only request-safe methods inside the scope, and
    /// only once the switch is on. One test, in this order: the switch is
    /// process-wide and never turns off.
    #[tokio::test]
    async fn the_router_scopes_request_safe_methods_only_when_switched_on() {
        let probe = ScopeProbe::default();
        assert!(!request_write_scope_enabled());
        let off = run_calls(&probe).await;
        assert_eq!(off.len(), CALLS.len(), "every call dispatched: {off:?}");
        assert!(
            off.iter().all(|(_, scoped)| !scoped),
            "switched off: {off:?}"
        );

        enable_request_write_scope();
        let on = run_calls(&probe).await;
        assert_eq!(
            on,
            [
                ("workspace.update", true),
                ("workspace.update", false),
                ("workspace.markSeen", true),
                ("workspace.dismissAttention", true),
                ("workspace.setAutoCommit", true),
                ("workspace.get", false),
            ]
        );
    }

    /// Exactly the proven slices are request-safe: the workspace row writes
    /// (slice 1), the note, task, comment and primitive writes (slice 2), and
    /// the workspace context, member and invite writes (slice 3), the
    /// discussion writes (slice 4), and the host invite revoke and app
    /// storage writes (slice 5).
    #[test]
    fn the_request_safe_methods_are_the_proven_slices() {
        let safe: Vec<_> = methods_labelled(RequestSafe).collect();
        assert_eq!(
            safe,
            [
                "agent.markSeen",
                "app.storage.delete",
                "app.storage.set",
                "comment.add",
                "comment.delete",
                "comment.resolveThread",
                "comment.respond",
                "discussion.delete",
                "discussion.react",
                "discussion.rename",
                "host.invite.revoke",
                "note.add",
                "note.create",
                "note.delete",
                "note.edit",
                "note.editLines",
                "note.lineAttribution.computeNow",
                "note.list",
                "note.move",
                "note.restoreVersion",
                "note.setContent",
                "note.update",
                "note.updateMetadata",
                "primitive.addAgentAction",
                "primitive.addCli",
                "primitive.addPatch",
                "primitive.addReference",
                "task.assignAgent",
                "task.convertBlocks",
                "task.createPrerequisite",
                "task.linkAgent",
                "task.markAsTask",
                "task.removeAgentFromAllTasks",
                "task.setRelations",
                "task.unlinkAgent",
                "task.update",
                "task.updateNoteStatus",
                "task.updateStatus",
                "workspace.dismissAttention",
                "workspace.invite.revoke",
                "workspace.markSeen",
                "workspace.members.add",
                "workspace.members.setRole",
                "workspace.setAutoCommit",
                "workspace.update",
                "workspace.updateContext",
                "workspace.updateUiContext",
            ]
        );
        assert_eq!(label("note.saveAsset"), Some(OwnerOnly));
        // Slice 5's named candidates that stay owner work, by inspection:
        // hook.cancel stops this process's hook run in flight and wakes the
        // owning agent; prMonitor.cancel drops this process's catch-up marker
        // and queued wake and wakes the owning agent; the push links rewrite a
        // process-cached state blob and kick this process's relay publisher.
        for owner_work in [
            "hook.cancel",
            "prMonitor.cancel",
            "push.createLink",
            "push.revokeLink",
        ] {
            assert_eq!(label(owner_work), Some(OwnerOnly), "{owner_work}");
        }
        assert_eq!(label("workspace.members.remove"), Some(OwnerOnly));
        assert_eq!(label("workspace.members.leave"), Some(OwnerOnly));
        assert_eq!(label("settings.update"), Some(OwnerOnly));
        assert_eq!(label("settings.reset"), Some(OwnerOnly));
        assert_eq!(label("discussion.stopAgent"), Some(OwnerOnly));
        assert_eq!(label("discussion.retryAgent"), Some(OwnerOnly));
        assert_eq!(label("discussion.send"), Some(OwnerOnly));
        assert_eq!(label("workspace.update"), Some(RequestSafe));
        assert_eq!(label("workspace.archive"), Some(OwnerOnly));
        assert_eq!(label("workspace.getPrimaryClient"), Some(OwnerOnly));
        assert_eq!(label("workspace.setPrimaryClient"), Some(OwnerOnly));
        assert_eq!(label("workspace.getBrowserClient"), Some(OwnerOnly));
        assert_eq!(label("workspace.setBrowserClient"), Some(OwnerOnly));
        assert_eq!(label("workspace.get"), Some(ReadOnly));
        assert_eq!(label("no.such.method"), None);
        let params = |v: serde_json::Value| v.as_object().unwrap().clone();
        assert!(request_safe_call(
            "workspace.update",
            &params(serde_json::json!({ "workspaceId": "w", "title": "t", "tags": [] }))
        ));
        for field in [
            "archived",
            "status",
            "repositoryPath",
            "branch",
            "setupScript",
            "prNumber",
            "aFieldAddedLater",
        ] {
            assert!(
                !request_safe_call(
                    "workspace.update",
                    &params(serde_json::json!({ "workspaceId": "w", "title": "t", field: null }))
                ),
                "{field}"
            );
        }
        assert!(request_safe_call(
            "workspace.markSeen",
            &params(serde_json::json!({ "workspaceId": "w", "status": "x" }))
        ));
    }
}
