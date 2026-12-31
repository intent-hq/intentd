//! Static resource classification and parameter key extraction for replica-refused
//! RPC methods (router phase 2, P2).
//!
//! Every method refused on a replica ([`crate::replica_gate::method_decision`] ==
//! [`crate::replica_gate::ReplicaDecision::Refuse`]) maps statically to one
//! [`ResourceClass`] and parameter key extractor, enforced at compile time and
//! frozen in `tests/goldens/replica_resource_classes.txt`. Adding a new refused
//! method without a mapping fails `cargo check` immediately.
//!
//! This module is pure data and JSON param inspection (no Postgres, no server
//! links, no runtime state) so `intent-transport` stays free of server-only
//! dependencies.

use serde_json::Value;

/// Resource class determining which holder owns a replica-refused method (P0 §3.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResourceClass {
    /// Tenant-wide state: resolves to the tenant lease holder.
    Tenant,
    /// Machine-bound work: prefers the live `machine-link` lease holder for the
    /// resolved machine id, falling back to the tenant lease holder when no live
    /// link lease exists or the workspace/call is tenant-local / unscoped.
    MachineLink(MachineKeyExtractor),
    /// Agent runtime: explicit slot resolving to the tenant holder in Phase 2,
    /// ready for a future `agent-runtime` lease.
    AgentRuntime(AgentKeyExtractor),
    /// Scripts & script monitors: explicit slot resolving to the tenant holder in
    /// Phase 2, ready for a future `script` lease.
    Script(ScriptKeyExtractor),
    /// Terminals: explicit slot resolving to the tenant holder in Phase 2, ready
    /// for a future `terminal` lease.
    Terminal(TerminalKeyExtractor),
    /// Connection-affine client->daemon calls: forwarded to the tenant holder
    /// (daemon->desktop reverse calls use the P4 registry).
    ConnectionAffine,
}

impl ResourceClass {
    /// Golden-file spelling of this class and its extractor.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tenant => "tenant",
            Self::MachineLink(MachineKeyExtractor::MachineId) => "machine-link/machineId",
            Self::MachineLink(MachineKeyExtractor::NodeId) => "machine-link/nodeId",
            Self::MachineLink(MachineKeyExtractor::WorkspaceId) => "machine-link/workspaceId",
            Self::MachineLink(MachineKeyExtractor::TargetWorkspaceId) => {
                "machine-link/targetWorkspaceId"
            }
            Self::MachineLink(MachineKeyExtractor::Unscoped) => "machine-link/unscoped",
            Self::AgentRuntime(AgentKeyExtractor::AgentId) => "agent-runtime/agentId",
            Self::AgentRuntime(AgentKeyExtractor::SessionId) => "agent-runtime/sessionId",
            Self::AgentRuntime(AgentKeyExtractor::WorkspaceId) => "agent-runtime/workspaceId",
            Self::AgentRuntime(AgentKeyExtractor::Unscoped) => "agent-runtime/unscoped",
            Self::Script(ScriptKeyExtractor::ScriptId) => "script/scriptId",
            Self::Script(ScriptKeyExtractor::MonitorId) => "script/monitorId",
            Self::Script(ScriptKeyExtractor::WorkspaceId) => "script/workspaceId",
            Self::Script(ScriptKeyExtractor::Unscoped) => "script/unscoped",
            Self::Terminal(TerminalKeyExtractor::TerminalId) => "terminal/terminalId",
            Self::Terminal(TerminalKeyExtractor::WorkspaceId) => "terminal/workspaceId",
            Self::Terminal(TerminalKeyExtractor::Unscoped) => "terminal/unscoped",
            Self::ConnectionAffine => "connection-affine",
        }
    }
}

/// How to extract a machine or workspace selector for a [`ResourceClass::MachineLink`] method.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MachineKeyExtractor {
    /// Direct machine id in `params.machineId`.
    MachineId,
    /// Direct node/machine id in `params.nodeId`.
    NodeId,
    /// Workspace id in `params.workspaceId` -> look up `workspace_home.node_id`.
    WorkspaceId,
    /// Cross-workspace target id in `params.targetWorkspaceId` -> look up `workspace_home.node_id`.
    TargetWorkspaceId,
    /// Unscoped / list / daemon-wide machine method -> tenant holder.
    Unscoped,
}

/// How to extract an agent selector for the [`ResourceClass::AgentRuntime`] slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AgentKeyExtractor {
    /// `params.agentId`.
    AgentId,
    /// `params.sessionId`.
    SessionId,
    /// `params.workspaceId`.
    WorkspaceId,
    /// Unscoped / daemon-wide agent method.
    Unscoped,
}

/// How to extract a script selector for the [`ResourceClass::Script`] slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScriptKeyExtractor {
    /// `params.scriptId`.
    ScriptId,
    /// `params.monitorId`.
    MonitorId,
    /// `params.workspaceId`.
    WorkspaceId,
    /// Unscoped script method.
    Unscoped,
}

/// How to extract a terminal selector for the [`ResourceClass::Terminal`] slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TerminalKeyExtractor {
    /// `params.terminalId`.
    TerminalId,
    /// `params.workspaceId`.
    WorkspaceId,
    /// Unscoped terminal method.
    Unscoped,
}

/// Concrete resource key extracted from `(method, params)` for holder resolution.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ResourceKey {
    /// Tenant-wide state -> tenant lease holder.
    Tenant,
    /// Direct machine id -> live `machine-link` lease holder (fallback: tenant holder).
    MachineId(String),
    /// Workspace id -> look up `workspace_home.node_id`; if `Some(machine_id)`,
    /// prefer its live `machine-link` lease holder (fallback: tenant holder);
    /// otherwise tenant holder.
    WorkspaceMachine(String),
    /// Unscoped machine-link call -> tenant holder.
    MachineUnscoped,
    /// Explicit slot for future `agent-runtime` lease (Phase 2: tenant holder).
    AgentRuntime(Option<String>),
    /// Explicit slot for future `script` lease (Phase 2: tenant holder).
    Script(Option<String>),
    /// Explicit slot for future `terminal` lease (Phase 2: tenant holder).
    Terminal(Option<String>),
    /// Connection-affine client->daemon call -> tenant holder.
    ConnectionAffine,
}

/// Static sorted table mapping every replica-refused method to its [`ResourceClass`].
const TENANT: ResourceClass = ResourceClass::Tenant;
const CONN_AFFINE: ResourceClass = ResourceClass::ConnectionAffine;
const ML_MACHINE: ResourceClass = ResourceClass::MachineLink(MachineKeyExtractor::MachineId);
const ML_NODE: ResourceClass = ResourceClass::MachineLink(MachineKeyExtractor::NodeId);
const ML_WS: ResourceClass = ResourceClass::MachineLink(MachineKeyExtractor::WorkspaceId);
const ML_TARGET_WS: ResourceClass =
    ResourceClass::MachineLink(MachineKeyExtractor::TargetWorkspaceId);
const ML_UNSCOPED: ResourceClass = ResourceClass::MachineLink(MachineKeyExtractor::Unscoped);
const AG_ID: ResourceClass = ResourceClass::AgentRuntime(AgentKeyExtractor::AgentId);
const AG_SESSION: ResourceClass = ResourceClass::AgentRuntime(AgentKeyExtractor::SessionId);
const AG_WS: ResourceClass = ResourceClass::AgentRuntime(AgentKeyExtractor::WorkspaceId);
const AG_UNSCOPED: ResourceClass = ResourceClass::AgentRuntime(AgentKeyExtractor::Unscoped);
const SC_ID: ResourceClass = ResourceClass::Script(ScriptKeyExtractor::ScriptId);
const SC_MONITOR: ResourceClass = ResourceClass::Script(ScriptKeyExtractor::MonitorId);
const SC_WS: ResourceClass = ResourceClass::Script(ScriptKeyExtractor::WorkspaceId);
const TM_ID: ResourceClass = ResourceClass::Terminal(TerminalKeyExtractor::TerminalId);
const TM_WS: ResourceClass = ResourceClass::Terminal(TerminalKeyExtractor::WorkspaceId);

pub const REPLICA_RESOURCE_CLASSES: &[(&str, ResourceClass)] = &[
    ("accept-changes.addRemote", ML_WS),
    ("accept-changes.execute", ML_WS),
    ("accept-changes.getStatus", ML_WS),
    ("accept-changes.mergePR", ML_WS),
    ("accept-changes.prepare", ML_WS),
    ("accept-changes.reconcile", ML_WS),
    ("accept-changes.release", ML_WS),
    ("agent.appendMessage", AG_ID),
    ("agent.cancelDelete", AG_ID),
    ("agent.cancelSubscriptions", AG_ID),
    ("agent.compact", AG_ID),
    ("agent.completeOnce", AG_WS),
    ("agent.create", AG_WS),
    ("agent.delegate", AG_WS),
    ("agent.delete", AG_ID),
    ("agent.diagnostics", AG_WS),
    ("agent.dismissQuestions", AG_ID),
    ("agent.editAndRegenerate", AG_ID),
    ("agent.editQueuedMessage", AG_ID),
    ("agent.enhancePrompt", AG_WS),
    ("agent.get", AG_ID),
    ("agent.getCondensedGroup", AG_ID),
    ("agent.getCondensedTimeline", AG_ID),
    ("agent.getConversation", AG_ID),
    ("agent.getCreationPreferences", AG_UNSCOPED),
    ("agent.getMessageBlock", AG_ID),
    ("agent.getModels", AG_UNSCOPED),
    ("agent.getQueue", AG_ID),
    ("agent.getSession", AG_SESSION),
    ("agent.getSessionStats", AG_SESSION),
    ("agent.getSubscriptions", AG_ID),
    ("agent.handOff", AG_ID),
    ("agent.importSession", AG_WS),
    ("agent.importableSessions.list", AG_UNSCOPED),
    ("agent.list", AG_WS),
    ("agent.listActive", AG_UNSCOPED),
    ("agent.listInterrupted", AG_UNSCOPED),
    ("agent.listUserMessages", AG_WS),
    ("agent.memoryUsage", AG_UNSCOPED),
    ("agent.pendingPermissions", AG_WS),
    ("agent.queueMessage", AG_ID),
    ("agent.removeQueuedMessage", AG_ID),
    ("agent.rename", AG_ID),
    ("agent.replaceMessages", AG_ID),
    ("agent.reportToParent", AG_WS),
    ("agent.resolveInterrupted", AG_ID),
    ("agent.resolveProposal", AG_ID),
    ("agent.resolveRpcProposal", AG_ID),
    ("agent.respondPermission", AG_UNSCOPED),
    ("agent.restore", AG_ID),
    ("agent.retire", AG_ID),
    ("agent.retry", AG_ID),
    ("agent.retrySetup", AG_ID),
    ("agent.rpcMethods", AG_UNSCOPED),
    ("agent.sendMessage", AG_ID),
    ("agent.sendQueuedMessageNow", AG_ID),
    ("agent.sendQueuedMessagesNow", AG_ID),
    ("agent.sendToTask", AG_WS),
    ("agent.setGoal", AG_ID),
    ("agent.setModel", AG_ID),
    ("agent.stop", AG_ID),
    ("agent.subscribe", AG_ID),
    ("agent.summary", AG_ID),
    ("agent.unsubscribe", AG_ID),
    ("agent.update", AG_ID),
    ("agent.wakeOrCreate", AG_WS),
    ("agent.workers.list", AG_WS),
    ("agent.workers.stop", AG_ID),
    ("agent.workers.subscribe", AG_WS),
    ("app.approve", CONN_AFFINE),
    ("app.complete", CONN_AFFINE),
    ("app.exec.run", CONN_AFFINE),
    ("app.fs.delete", CONN_AFFINE),
    ("app.fs.list", CONN_AFFINE),
    ("app.fs.mkdir", CONN_AFFINE),
    ("app.fs.read", CONN_AFFINE),
    ("app.fs.stat", CONN_AFFINE),
    ("app.fs.write", CONN_AFFINE),
    ("app.get", CONN_AFFINE),
    ("app.install", CONN_AFFINE),
    ("app.list", CONN_AFFINE),
    ("app.models.list", CONN_AFFINE),
    ("app.network.fetch", CONN_AFFINE),
    ("app.notify", CONN_AFFINE),
    ("app.pendingPermissions", CONN_AFFINE),
    ("app.readBundle", CONN_AFFINE),
    ("app.respondPermission", CONN_AFFINE),
    ("app.revoke", CONN_AFFINE),
    ("app.secrets.dismiss", CONN_AFFINE),
    ("app.secrets.forget", CONN_AFFINE),
    ("app.secrets.list", CONN_AFFINE),
    ("app.secrets.provide", CONN_AFFINE),
    ("app.secrets.request", CONN_AFFINE),
    ("app.session.attach", CONN_AFFINE),
    ("app.session.close", CONN_AFFINE),
    ("app.session.grantPath", CONN_AFFINE),
    ("app.session.open", CONN_AFFINE),
    ("app.storage.delete", CONN_AFFINE),
    ("app.storage.get", CONN_AFFINE),
    ("app.storage.list", CONN_AFFINE),
    ("app.storage.set", CONN_AFFINE),
    ("app.uninstall", CONN_AFFINE),
    ("app.workspaces.get", CONN_AFFINE),
    ("app.workspaces.list", CONN_AFFINE),
    ("backends.report", CONN_AFFINE),
    ("browser.closeTab", CONN_AFFINE),
    ("browser.exec", CONN_AFFINE),
    ("browser.listTabs", CONN_AFFINE),
    ("browser.navigateTab", CONN_AFFINE),
    ("browser.removeTab", CONN_AFFINE),
    ("browser.syncTabs", CONN_AFFINE),
    ("browser.upsertTab", CONN_AFFINE),
    ("chat.subscribe", AG_WS),
    ("client.list", TENANT),
    ("cloudMachines.configure", ML_UNSCOPED),
    ("cloudMachines.kill", ML_MACHINE),
    ("cloudMachines.list", ML_UNSCOPED),
    ("cloudMachines.pause", ML_MACHINE),
    ("cloudMachines.remove", ML_UNSCOPED),
    ("crossWorkspace.listNotes", ML_TARGET_WS),
    ("crossWorkspace.listSiblings", TENANT),
    ("crossWorkspace.readNote", ML_TARGET_WS),
    ("debug.sampleStacks", CONN_AFFINE),
    ("desktop.getState", CONN_AFFINE),
    ("desktop.pushFrame", CONN_AFFINE),
    ("desktop.respondPermission", CONN_AFFINE),
    ("desktop.revoke", CONN_AFFINE),
    ("desktop.setPermission", CONN_AFFINE),
    ("discussion.retryAgent", AG_ID),
    ("discussion.send", AG_WS),
    ("discussion.stopAgent", AG_ID),
    ("event.agentActivity", AG_WS),
    ("executor.invite.create", ML_UNSCOPED),
    ("executor.list", ML_UNSCOPED),
    ("executor.mint", ML_UNSCOPED),
    ("executor.revoke", ML_UNSCOPED),
    ("file-tracking.getAgentLocks", ML_WS),
    ("file-tracking.getChanges", ML_WS),
    ("file-tracking.loadCommits", ML_WS),
    ("file-tracking.stage", ML_WS),
    ("file-tracking.unstage", ML_WS),
    ("file.attachmentUpload.abort", ML_UNSCOPED),
    ("file.attachmentUpload.begin", ML_UNSCOPED),
    ("file.attachmentUpload.chunk", ML_UNSCOPED),
    ("file.attachmentUpload.commit", ML_UNSCOPED),
    ("file.delete", ML_WS),
    ("file.exists", ML_WS),
    ("file.getAttachmentInfo", ML_WS),
    ("file.list", ML_WS),
    ("file.mkdir", ML_WS),
    ("file.placeAttachment", ML_WS),
    ("file.read", ML_WS),
    ("file.readChunk", ML_WS),
    ("file.rename", ML_WS),
    ("file.stat", ML_WS),
    ("file.tree", ML_WS),
    ("file.write", ML_WS),
    ("git.agentCommit", ML_WS),
    ("git.branchDiff", ML_WS),
    ("git.branchStatus", ML_WS),
    ("git.changes", ML_WS),
    ("git.checkMergeConflicts", ML_WS),
    ("git.checkoutBranch", ML_WS),
    ("git.clone", ML_UNSCOPED),
    ("git.commitDetails", ML_WS),
    ("git.commits", ML_WS),
    ("git.createBranch", ML_WS),
    ("git.diffs", ML_WS),
    ("git.discard", ML_WS),
    ("git.fetch", ML_WS),
    ("git.getBranches", ML_WS),
    ("git.getConfig", ML_WS),
    ("git.getRemoteUrl", ML_WS),
    ("git.numstat", ML_WS),
    ("git.pull", ML_WS),
    ("git.push", ML_WS),
    ("git.removeLockFile", ML_WS),
    ("git.renameBranch", ML_WS),
    ("git.showFile", ML_WS),
    ("git.showFileChunk", ML_WS),
    ("git.stage", ML_WS),
    ("git.stageHunk", ML_WS),
    ("git.status", ML_WS),
    ("git.unstage", ML_WS),
    ("git.unstageHunk", ML_WS),
    ("gitRoot.list", ML_WS),
    ("github.authStatus", TENANT),
    ("github.branches.list", TENANT),
    ("github.branches.listCached", TENANT),
    ("github.cancelAuth", TENANT),
    ("github.connect", TENANT),
    ("github.getReviewThreads", TENANT),
    ("github.getUser", TENANT),
    ("github.identityProof.create", TENANT),
    ("github.identityProof.delete", TENANT),
    ("github.issues.get", TENANT),
    ("github.issues.list", TENANT),
    ("github.issues.search", TENANT),
    ("github.listReviewComments", TENANT),
    ("github.pulls.checks", TENANT),
    ("github.pulls.create", TENANT),
    ("github.pulls.files", TENANT),
    ("github.pulls.get", TENANT),
    ("github.pulls.list", TENANT),
    ("github.pulls.merge", TENANT),
    ("github.pulls.reviews", TENANT),
    ("github.pulls.search", TENANT),
    ("github.pulls.updateBranch", TENANT),
    ("github.relatedRepos.list", TENANT),
    ("github.replyReviewComment", TENANT),
    ("github.repoConfig.get", TENANT),
    ("github.repos.create", TENANT),
    ("github.repos.get", TENANT),
    ("github.repos.list", TENANT),
    ("github.repos.owners", TENANT),
    ("github.repos.search", TENANT),
    ("github.resolveThread", TENANT),
    ("github.revoke", TENANT),
    ("github.unresolveThread", TENANT),
    ("github.users.search", TENANT),
    ("hook.cancel", TENANT),
    ("hook.list", TENANT),
    ("hook.runNow", TENANT),
    ("host.checkAuggie", ML_WS),
    ("host.checkGh", ML_WS),
    ("host.checkGit", ML_WS),
    ("host.checkNode", ML_WS),
    ("host.createDirectory", ML_WS),
    ("host.directoryStatus", ML_WS),
    ("host.env", ML_WS),
    ("host.exec", ML_WS),
    ("host.execStream", ML_UNSCOPED),
    ("host.execStream.cancel", ML_UNSCOPED),
    ("host.execStream.write", ML_UNSCOPED),
    ("host.executionContext", ML_WS),
    ("host.findApp", ML_WS),
    ("host.findBinary", ML_WS),
    ("host.invite.create", TENANT),
    ("host.invite.searchAccounts", TENANT),
    ("host.listDirectory", ML_WS),
    ("host.listInstalledEditors", ML_WS),
    ("host.members.remove", TENANT),
    ("host.openInEditor", ML_WS),
    ("host.prepareProviderAdapters", ML_WS),
    ("host.providerAuthStatus", ML_WS),
    ("host.providerDiscovery", ML_WS),
    ("host.providerTestPrompt", ML_WS),
    ("host.status", TENANT),
    ("host.toolAvailability", ML_WS),
    ("identity.authStatus", TENANT),
    ("identity.cancelAuth", TENANT),
    ("identity.connect", TENANT),
    ("identity.getUser", TENANT),
    ("identity.revoke", TENANT),
    ("identity.select", TENANT),
    ("input.autocomplete", TENANT),
    ("invite.accept", TENANT),
    ("invite.challenge", TENANT),
    ("invite.inspect", TENANT),
    ("invite.prove", TENANT),
    ("linear.authStatus", TENANT),
    ("linear.createIssue", TENANT),
    ("linear.getIssue", TENANT),
    ("linear.listIssues", TENANT),
    ("linear.listLabels", TENANT),
    ("linear.listProjects", TENANT),
    ("linear.listTeams", TENANT),
    ("linear.listWorkflowStates", TENANT),
    ("linear.searchIssues", TENANT),
    ("linear.updateIssue", TENANT),
    ("linear.viewer", TENANT),
    ("mcp.elicitation.list", TENANT),
    ("mcp.elicitation.respond", TENANT),
    ("mcp.events.cancel", TENANT),
    ("mcp.events.list", TENANT),
    ("mcp.oauth.delete", TENANT),
    ("mcp.oauth.get", TENANT),
    ("mcp.oauth.list", TENANT),
    ("mcp.oauth.set", TENANT),
    ("mcp.servers.create", TENANT),
    ("mcp.servers.delete", TENANT),
    ("mcp.servers.getStatus", TENANT),
    ("mcp.servers.list", TENANT),
    ("mcp.servers.restart", TENANT),
    ("mcp.servers.toggle", TENANT),
    ("mcp.servers.update", TENANT),
    ("mcp.testConnection", TENANT),
    ("media.mintTicket", ML_WS),
    ("metrics.getAgentStats", AG_UNSCOPED),
    ("models.list", TENANT),
    ("note.readAsset", TENANT),
    ("note.readAssetChunk", TENANT),
    ("note.saveAsset", TENANT),
    ("pairing.getInfo", TENANT),
    ("pairing.getSelfInfo", TENANT),
    ("plugin.install", TENANT),
    ("plugin.list", TENANT),
    ("plugin.toggle", TENANT),
    ("plugin.uninstall", TENANT),
    ("plugin.update", TENANT),
    ("pr.refresh", TENANT),
    ("prMonitor.cancel", TENANT),
    ("prMonitor.flush", TENANT),
    ("principal.list", TENANT),
    ("principal.me", TENANT),
    ("principal.revokeSelf", TENANT),
    ("providers.authFlow.cancel", TENANT),
    ("providers.authFlow.deliverCallback", TENANT),
    ("providers.authFlow.start", TENANT),
    ("providers.authFlow.status", TENANT),
    ("providers.authFlow.submitCode", TENANT),
    ("providers.catalog", TENANT),
    ("providers.profiles.create", TENANT),
    ("providers.profiles.delete", TENANT),
    ("providers.profiles.list", TENANT),
    ("providers.profiles.reorder", TENANT),
    ("providers.profiles.update", TENANT),
    ("providers.profiles.updateDefault", TENANT),
    ("push.createLink", TENANT),
    ("push.revokeLink", TENANT),
    ("push.status", TENANT),
    ("remoteLinkTraffic.snapshot", ML_UNSCOPED),
    ("remoteLinkTraffic.start", ML_UNSCOPED),
    ("remoteLinkTraffic.stop", ML_UNSCOPED),
    ("remoteMachines.add", ML_MACHINE),
    ("remoteMachines.backendInfo", ML_UNSCOPED),
    ("remoteMachines.claim", ML_UNSCOPED),
    ("remoteMachines.list", ML_UNSCOPED),
    ("remoteMachines.models", ML_NODE),
    ("remoteMachines.order", ML_UNSCOPED),
    ("remoteMachines.refresh", ML_MACHINE),
    ("remoteMachines.remove", ML_MACHINE),
    ("remoteMachines.setOrder", ML_UNSCOPED),
    ("remoteMachines.setRole", ML_UNSCOPED),
    ("remoteMachines.setStrategy", ML_UNSCOPED),
    ("remoteMachines.transferExport", ML_UNSCOPED),
    ("remoteMachines.transferImport", ML_UNSCOPED),
    ("repo.list", ML_UNSCOPED),
    ("repo.remove", ML_UNSCOPED),
    ("repo.warmCache", ML_UNSCOPED),
    ("repoConfig.ensureDir", ML_WS),
    ("repoConfig.get", ML_WS),
    ("repoConfig.has", ML_WS),
    ("repoConfig.save", ML_WS),
    ("rules.get", TENANT),
    ("rules.list", TENANT),
    ("rules.update", TENANT),
    ("savedHosts.exportSecrets", TENANT),
    ("savedHosts.list", TENANT),
    ("savedHosts.remove", TENANT),
    ("savedHosts.upsert", TENANT),
    ("script.archive", SC_WS),
    ("script.create", SC_WS),
    ("script.get", SC_ID),
    ("script.list", SC_WS),
    ("script.output", SC_ID),
    ("script.remove", SC_ID),
    ("script.restart", SC_ID),
    ("script.restore", SC_WS),
    ("script.run", SC_ID),
    ("script.start", SC_ID),
    ("script.status", SC_ID),
    ("script.stop", SC_ID),
    ("scriptMonitor.cancel", SC_MONITOR),
    ("scriptMonitor.cancelRun", SC_MONITOR),
    ("scriptMonitor.get", SC_MONITOR),
    ("scriptMonitor.list", SC_WS),
    ("search.cancel", ML_UNSCOPED),
    ("search.codebase", ML_WS),
    ("search.events", TENANT),
    ("search.fileNames", ML_WS),
    ("search.inFiles", ML_WS),
    ("search.messages", TENANT),
    ("search.notes", TENANT),
    ("secret.dismiss", TENANT),
    ("secret.forget", TENANT),
    ("secret.list", TENANT),
    ("secret.provide", TENANT),
    ("sentry.assignIssue", TENANT),
    ("sentry.authStatus", TENANT),
    ("sentry.getIssue", TENANT),
    ("sentry.ignoreIssue", TENANT),
    ("sentry.listIssues", TENANT),
    ("sentry.listProjects", TENANT),
    ("sentry.resolveIssue", TENANT),
    ("sentry.searchIssues", TENANT),
    ("server.pairingInfo", TENANT),
    ("server.rotateToken", TENANT),
    ("settings.get", TENANT),
    ("settings.list", TENANT),
    ("settings.reset", TENANT),
    ("settings.update", TENANT),
    ("skill.list", TENANT),
    ("skill.read", TENANT),
    ("sourceControl.authStatus", TENANT),
    ("sourceControl.cancelAuth", TENANT),
    ("sourceControl.checkout.branches", TENANT),
    ("sourceControl.checkout.capture", TENANT),
    ("sourceControl.checkout.createProject", TENANT),
    ("sourceControl.checkout.namespaces", TENANT),
    ("sourceControl.checkout.project", TENANT),
    ("sourceControl.checkout.projects", TENANT),
    ("sourceControl.checkout.release", TENANT),
    ("sourceControl.checkout.repoConfig", TENANT),
    ("sourceControl.checkout.warm", TENANT),
    ("sourceControl.connect", TENANT),
    ("sourceControl.getUser", TENANT),
    ("sourceControl.gitlab.childGit.get", TENANT),
    ("sourceControl.gitlab.childGit.set", TENANT),
    ("sourceControl.identityProof.create", TENANT),
    ("sourceControl.identityProof.delete", TENANT),
    ("sourceControl.read.capture", TENANT),
    ("sourceControl.read.captureScoped", TENANT),
    ("sourceControl.read.detail", TENANT),
    ("sourceControl.read.detailScoped", TENANT),
    ("sourceControl.read.discussions", TENANT),
    ("sourceControl.read.list", TENANT),
    ("sourceControl.read.release", TENANT),
    ("sourceControl.read.releaseScoped", TENANT),
    ("sourceControl.read.resolveKnownRepository", TENANT),
    ("sourceControl.revoke", TENANT),
    ("specialist.create", TENANT),
    ("specialist.delete", TENANT),
    ("specialist.edit", TENANT),
    ("specialist.get", TENANT),
    ("specialist.list", TENANT),
    ("stats.getRateHistory", TENANT),
    ("stats.getUsage", TENANT),
    ("storage.delete", TENANT),
    ("storage.runCleanup", TENANT),
    ("storage.scan", TENANT),
    ("storage.status", TENANT),
    ("system.gitCredential", TENANT),
    ("system.requestUpdate", CONN_AFFINE),
    ("terminal.create", TM_WS),
    ("terminal.getBuffer", TM_ID),
    ("terminal.kill", TM_ID),
    ("terminal.list", TM_WS),
    ("terminal.readOutput", TM_ID),
    ("terminal.resize", TM_ID),
    ("terminal.targets", TM_WS),
    ("terminal.write", TM_ID),
    ("unsloth.status", TENANT),
    ("unsloth.stop", TENANT),
    ("voice.getWorkspaceVocabulary", TENANT),
    ("voice.transcribe", TENANT),
    ("voice.whisperModels.delete", TENANT),
    ("voice.whisperModels.download", TENANT),
    ("voice.whisperModels.list", TENANT),
    ("workspace.archive", TENANT),
    ("workspace.cancelDelete", TENANT),
    ("workspace.cleanup", TENANT),
    ("workspace.create", TENANT),
    ("workspace.delete", TENANT),
    ("workspace.detectProjectType", ML_WS),
    ("workspace.diskUsage", ML_WS),
    ("workspace.export.abort", ML_UNSCOPED),
    ("workspace.export.finalize", ML_UNSCOPED),
    ("workspace.export.read", ML_UNSCOPED),
    ("workspace.export.start", ML_UNSCOPED),
    ("workspace.findRepositories", ML_UNSCOPED),
    ("workspace.generateSetupScript", ML_WS),
    ("workspace.get", TENANT),
    ("workspace.getAutoCommit", TENANT),
    ("workspace.getPrimaryClient", TENANT),
    ("workspace.getSetupScript", ML_WS),
    ("workspace.getTokenUsage", TENANT),
    ("workspace.import.abort", ML_UNSCOPED),
    ("workspace.import.begin", ML_UNSCOPED),
    ("workspace.import.chunk", ML_UNSCOPED),
    ("workspace.import.commit", ML_UNSCOPED),
    ("workspace.initializeRepository", ML_UNSCOPED),
    ("workspace.invite.create", TENANT),
    ("workspace.list", TENANT),
    ("workspace.listPullRequests", TENANT),
    ("workspace.localChanges", ML_WS),
    ("workspace.members.leave", TENANT),
    ("workspace.members.list", TENANT),
    ("workspace.members.remove", TENANT),
    ("workspace.repositoryContext", ML_WS),
    ("workspace.repositoryContext.capture", ML_WS),
    ("workspace.repositoryContext.release", ML_WS),
    ("workspace.repositorySelection.capture", ML_WS),
    ("workspace.repositorySelection.reconcile", ML_WS),
    ("workspace.repositorySelection.release", ML_WS),
    ("workspace.repositorySelection.reset", ML_WS),
    ("workspace.repositorySelection.save", ML_WS),
    ("workspace.restore", TENANT),
    ("workspace.retire", TENANT),
    ("workspace.saveSetupScript", ML_WS),
    ("workspace.setHome", ML_WS),
    ("workspace.setPrimaryClient", TENANT),
    ("workspace.subscribe", TENANT),
    ("workspace.transfer.plan", ML_WS),
    ("workspace.unarchive", TENANT),
];

const fn all_refused_in_slice_are_mapped(methods: &[&str]) -> bool {
    let mut i = 0;
    while i < methods.len() {
        let method = methods[i];
        if matches!(
            crate::replica_gate::const_method_decision(method),
            crate::replica_gate::ReplicaDecision::Refuse
        ) && crate::policy_assert::find_sorted_pair(REPLICA_RESOURCE_CLASSES, method).is_none()
        {
            return false;
        }
        i += 1;
    }
    true
}

const fn all_mapped_entries_are_cataloged_and_refused() -> bool {
    let mut i = 0;
    while i < REPLICA_RESOURCE_CLASSES.len() {
        let method = REPLICA_RESOURCE_CLASSES[i].0;
        if !crate::catalog::is_client_callable(method)
            || !matches!(
                crate::replica_gate::const_method_decision(method),
                crate::replica_gate::ReplicaDecision::Refuse
            )
        {
            return false;
        }
        i += 1;
    }
    true
}

const _: () = {
    use crate::catalog::{FASTPATH_METHODS, ROUTER_METHODS, SUBSCRIPTION_CHANNEL_METHODS};
    use crate::policy_assert::is_strictly_sorted_pairs;

    assert!(
        is_strictly_sorted_pairs(REPLICA_RESOURCE_CLASSES),
        "replica_resource.rs: REPLICA_RESOURCE_CLASSES must be strictly sorted with no duplicates"
    );
    assert!(
        all_mapped_entries_are_cataloged_and_refused(),
        "replica_resource.rs: every REPLICA_RESOURCE_CLASSES entry must be a replica-refused client-callable method"
    );
    assert!(
        all_refused_in_slice_are_mapped(ROUTER_METHODS)
            && all_refused_in_slice_are_mapped(FASTPATH_METHODS)
            && all_refused_in_slice_are_mapped(SUBSCRIPTION_CHANNEL_METHODS),
        "replica_resource.rs: every replica-refused method must be mapped in REPLICA_RESOURCE_CLASSES"
    );
};

/// Look up the static [`ResourceClass`] for `method` (canonicalised).
///
/// Also maps conditionally-refused `workspace.update` to [`ResourceClass::Tenant`].
/// Returns `None` for local-only or unknown methods.
#[must_use]
pub fn classify_method(method: &str) -> Option<ResourceClass> {
    let canonical = crate::catalog::canonical_method(method);
    if canonical == "workspace.update" {
        return Some(ResourceClass::Tenant);
    }
    REPLICA_RESOURCE_CLASSES
        .binary_search_by_key(&canonical, |(m, _)| *m)
        .ok()
        .map(|idx| REPLICA_RESOURCE_CLASSES[idx].1)
}

fn non_empty_str_param(params: &Value, key: &str) -> Option<String> {
    params
        .as_object()?
        .get(key)?
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Extract the [`ResourceKey`] for `(method, params)`.
///
/// Unknown methods default to [`ResourceKey::Tenant`] so the tenant holder can
/// return `-32601 Method not found`.
#[must_use]
pub fn extract_resource_key(method: &str, params: &Value) -> ResourceKey {
    let Some(class) = classify_method(method) else {
        return ResourceKey::Tenant;
    };
    match class {
        ResourceClass::Tenant => ResourceKey::Tenant,
        ResourceClass::ConnectionAffine => ResourceKey::ConnectionAffine,
        ResourceClass::MachineLink(extractor) => match extractor {
            MachineKeyExtractor::MachineId => non_empty_str_param(params, "machineId")
                .map_or(ResourceKey::MachineUnscoped, ResourceKey::MachineId),
            MachineKeyExtractor::NodeId => non_empty_str_param(params, "nodeId")
                .map_or(ResourceKey::MachineUnscoped, ResourceKey::MachineId),
            MachineKeyExtractor::WorkspaceId => non_empty_str_param(params, "workspaceId")
                .map_or(ResourceKey::MachineUnscoped, ResourceKey::WorkspaceMachine),
            MachineKeyExtractor::TargetWorkspaceId => {
                non_empty_str_param(params, "targetWorkspaceId")
                    .map_or(ResourceKey::MachineUnscoped, ResourceKey::WorkspaceMachine)
            }
            MachineKeyExtractor::Unscoped => ResourceKey::MachineUnscoped,
        },
        ResourceClass::AgentRuntime(extractor) => {
            let key = match extractor {
                AgentKeyExtractor::AgentId => non_empty_str_param(params, "agentId"),
                AgentKeyExtractor::SessionId => non_empty_str_param(params, "sessionId"),
                AgentKeyExtractor::WorkspaceId => non_empty_str_param(params, "workspaceId"),
                AgentKeyExtractor::Unscoped => None,
            };
            ResourceKey::AgentRuntime(key)
        }
        ResourceClass::Script(extractor) => {
            let key = match extractor {
                ScriptKeyExtractor::ScriptId => non_empty_str_param(params, "scriptId"),
                ScriptKeyExtractor::MonitorId => non_empty_str_param(params, "monitorId"),
                ScriptKeyExtractor::WorkspaceId => non_empty_str_param(params, "workspaceId"),
                ScriptKeyExtractor::Unscoped => None,
            };
            ResourceKey::Script(key)
        }
        ResourceClass::Terminal(extractor) => {
            let key = match extractor {
                TerminalKeyExtractor::TerminalId => non_empty_str_param(params, "terminalId"),
                TerminalKeyExtractor::WorkspaceId => non_empty_str_param(params, "workspaceId"),
                TerminalKeyExtractor::Unscoped => None,
            };
            ResourceKey::Terminal(key)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fmt::Write as _;

    use serde_json::json;

    use super::*;
    use crate::catalog::tests::client_callable_universe;
    use crate::replica_gate::{method_decision, ReplicaDecision};

    const GOLDEN_REL: &str = "tests/goldens/replica_resource_classes.txt";
    const REGENERATE: &str = "INTENTD_UPDATE_GOLDENS=1 cargo test -p intent-transport --lib replica_resource::tests::every_refused_method_has_a_resource_class_and_extractor";

    fn render_golden() -> Result<String, Vec<String>> {
        let mut unmapped = Vec::new();
        let mut out = String::from(
            "# Golden list of every replica-refused method's ResourceClass and key extractor (P2):\n\
             # Every method refused on a replica (forward or refuse in replica_methods.txt)\n\
             # must appear here. Adding a new refused method without a mapping in\n\
             # crates/intent-transport/src/replica_resource.rs fails CI. Generated from\n\
             # crates/intent-transport/src/replica_resource.rs; do not hand-edit. Regenerate:\n",
        );
        let _ = writeln!(out, "#   {REGENERATE}");
        for method in client_callable_universe() {
            if method_decision(&method) != ReplicaDecision::Refuse {
                continue;
            }
            match classify_method(&method) {
                Some(class) => {
                    let _ = writeln!(out, "{method} {}", class.as_str());
                }
                None => unmapped.push(method),
            }
        }
        if unmapped.is_empty() {
            Ok(out)
        } else {
            Err(unmapped)
        }
    }

    fn entries(text: &str) -> BTreeSet<String> {
        text.lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn every_refused_method_has_a_resource_class_and_extractor() {
        let expected = match render_golden() {
            Ok(text) => text,
            Err(unmapped) => panic!(
                "Unmapped replica-refused methods ({}): add each to REPLICA_RESOURCE_CLASSES in \
                 crates/intent-transport/src/replica_resource.rs:\n  {}",
                unmapped.len(),
                unmapped.join("\n  ")
            ),
        };
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(GOLDEN_REL);
        if std::env::var("INTENTD_UPDATE_GOLDENS").is_ok_and(|v| v == "1") {
            std::fs::write(&path, &expected).expect("write replica_resource_classes golden");
            return;
        }
        let actual = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| {
                panic!(
                    "cannot read {}: {e}. Generate it with:\n  {REGENERATE}",
                    path.display()
                )
            })
            .replace("\r\n", "\n");
        if actual == expected {
            return;
        }
        let (want, have) = (entries(&expected), entries(&actual));
        let mut msg = String::from(
            "Replica resource class golden drift: update REPLICA_RESOURCE_CLASSES and regenerate:\n",
        );
        for row in want.difference(&have) {
            let _ = writeln!(msg, "  + {row}");
        }
        for row in have.difference(&want) {
            let _ = writeln!(msg, "  - {row}");
        }
        let _ = write!(msg, "Regenerate with:\n  {REGENERATE}");
        panic!("{msg}");
    }

    #[test]
    fn table_is_sorted_unique_and_matches_refused_universe() {
        let universe = client_callable_universe();
        let names: Vec<&str> = REPLICA_RESOURCE_CLASSES.iter().map(|(m, _)| *m).collect();
        let mut sorted = names.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(
            names, sorted,
            "REPLICA_RESOURCE_CLASSES must be sorted and unique"
        );
        for (method, _) in REPLICA_RESOURCE_CLASSES {
            assert!(
                universe.contains(*method),
                "{method} in REPLICA_RESOURCE_CLASSES is not in client_callable_universe"
            );
            assert_eq!(
                method_decision(method),
                ReplicaDecision::Refuse,
                "{method} in REPLICA_RESOURCE_CLASSES is not refused on a replica"
            );
        }
    }

    #[test]
    fn extractors_cover_every_resource_class() {
        assert_eq!(
            extract_resource_key("remoteMachines.refresh", &json!({ "machineId": "m-1" })),
            ResourceKey::MachineId("m-1".to_owned())
        );
        assert_eq!(
            extract_resource_key("remoteMachines.models", &json!({ "nodeId": "n-1" })),
            ResourceKey::MachineId("n-1".to_owned())
        );
        assert_eq!(
            extract_resource_key("remoteMachines.models", &json!({})),
            ResourceKey::MachineUnscoped
        );
        assert_eq!(
            extract_resource_key("file.read", &json!({ "workspaceId": "ws-1" })),
            ResourceKey::WorkspaceMachine("ws-1".to_owned())
        );
        assert_eq!(
            extract_resource_key(
                "crossWorkspace.readNote",
                &json!({ "targetWorkspaceId": "ws-2" })
            ),
            ResourceKey::WorkspaceMachine("ws-2".to_owned())
        );
        assert_eq!(
            extract_resource_key("host.exec", &json!({})),
            ResourceKey::MachineUnscoped
        );
        assert_eq!(
            extract_resource_key("agent.sendMessage", &json!({ "agentId": "ag-1" })),
            ResourceKey::AgentRuntime(Some("ag-1".to_owned()))
        );
        assert_eq!(
            extract_resource_key("script.start", &json!({ "scriptId": "sc-1" })),
            ResourceKey::Script(Some("sc-1".to_owned()))
        );
        assert_eq!(
            extract_resource_key("terminal.write", &json!({ "terminalId": "tm-1" })),
            ResourceKey::Terminal(Some("tm-1".to_owned()))
        );
        assert_eq!(
            extract_resource_key("browser.exec", &json!({})),
            ResourceKey::ConnectionAffine
        );
        assert_eq!(
            extract_resource_key("workspace.archive", &json!({ "workspaceId": "ws-1" })),
            ResourceKey::Tenant
        );
        assert_eq!(
            extract_resource_key(
                "workspace.update",
                &json!({ "workspaceId": "ws-1", "archived": true })
            ),
            ResourceKey::Tenant
        );
    }
}
