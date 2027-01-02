//! Protocol v2.0 method catalog — frozen wire-contract constants.
//!
//! This module enumerates the complete JSON-RPC surface frozen as protocol v2.0.
//! Every client-callable method, alias, notification, and reverse RPC is cataloged
//! here. The golden test (`catalog/tests.rs`) enforces that any surface drift
//! (added/removed/renamed methods) fails CI with a clear "update the catalog +
//! docs/protocol/ + bump protocol version" message.
//!
//! The one runtime artifact here is [`COLLABORATOR_METHODS`]: the default-deny
//! allowlist of methods a connection bound to a non-administrator principal
//! may call (multiplayer w3). Its golden test asserts every cataloged method is
//! either on the list or named in the refused remainder, so adding a method
//! without classifying it fails CI.
//!
//! [`PAYLOAD_CLASSES`] and [`SNAPSHOT_CHANNELS`] classify the same surface by
//! response size for the payload-budget sweep in `intent-app`; their goldens
//! likewise fail CI until a new method or snapshot channel is classified.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

#[cfg(test)]
mod cloud_tenant_tests;

#[cfg(test)]
mod node_mode_tests;
#[cfg(test)]
pub(crate) mod tests;

/// JSON-RPC error code for a request the bound principal may not make:
/// a non-administrator calling a method outside [`COLLABORATOR_METHODS`],
/// or an owner-only transport surface (`host.*`, `browser.*`, `forward.*`,
/// reverse RPCs). Server-defined range, next to `-32001 Unauthorized`.
pub const FORBIDDEN_ERROR_CODE: i32 = -32003;

/// Human message paired with [`FORBIDDEN_ERROR_CODE`].
pub const FORBIDDEN_ERROR_MESSAGE: &str = "Forbidden";

/// Router methods (canonical, dispatched via `router::dispatch`).
///
/// These are the 334 canonical methods routed through the per-namespace dispatch matches in
/// `router.rs` (aliases are listed separately in `METHOD_ALIASES`; the dispatch
/// arms match both canonical and alias spellings). Every method here is guaranteed
/// to return `-32601 Method not found` when the method name is unknown, or a domain
/// error code (never `-32601`) when the method is recognized but fails for other reasons.
///
/// Public (not `cfg(test)`) so intent-app's router-gating tests, which need the
/// feature crates registered, can sweep the same list.
pub const ROUTER_METHODS: &[&str] = &[
    "accept-changes.addRemote",
    "accept-changes.execute",
    "accept-changes.getStatus",
    "accept-changes.mergePR",
    "accept-changes.prepare",
    "accept-changes.reconcile",
    "accept-changes.release",
    "agent.appendMessage",
    "agent.cancelDelete",
    "agent.cancelSubscriptions",
    "agent.compact",
    "agent.completeOnce",
    "agent.create",
    "agent.delegate",
    "agent.delete",
    "agent.diagnostics",
    "agent.dismissQuestions",
    "agent.editAndRegenerate",
    "agent.editQueuedMessage",
    "agent.enhancePrompt",
    "agent.get",
    "agent.getCondensedGroup",
    "agent.getCondensedTimeline",
    "agent.getConversation",
    "agent.getCreationPreferences",
    "agent.getMessageBlock",
    "agent.getModels",
    "agent.getQueue",
    "agent.getSession",
    "agent.getSessionStats",
    "agent.getSubscriptions",
    "agent.handOff",
    "agent.importSession",
    "agent.importableSessions.list",
    "agent.list",
    "agent.listActive",
    "agent.listInterrupted",
    "agent.listUserMessages",
    "agent.markSeen",
    "agent.memoryUsage",
    "agent.pendingPermissions",
    "agent.queueMessage",
    "agent.removeQueuedMessage",
    "agent.rename",
    "agent.replaceMessages",
    "agent.reportToParent",
    "agent.resolveInterrupted",
    "agent.resolveProposal",
    "agent.resolveRpcProposal",
    "agent.respondPermission",
    "agent.restore",
    "agent.retire",
    "agent.retry",
    "agent.retrySetup",
    "agent.rpcMethods",
    "agent.sendMessage",
    "agent.sendQueuedMessageNow",
    "agent.sendQueuedMessagesNow",
    "agent.sendToTask",
    "agent.setGoal",
    "agent.setModel",
    "agent.stop",
    "agent.subscribe",
    "agent.summary",
    "agent.unsubscribe",
    "agent.update",
    "agent.wakeOrCreate",
    "agent.workers.list",
    "agent.workers.stop",
    "app.approve",
    "app.audit.list",
    "app.complete",
    "app.exec.run",
    "app.fs.delete",
    "app.fs.list",
    "app.fs.mkdir",
    "app.fs.read",
    "app.fs.stat",
    "app.fs.write",
    "app.get",
    "app.install",
    "app.list",
    "app.models.list",
    "app.network.fetch",
    "app.notify",
    "app.pendingPermissions",
    "app.readBundle",
    "app.respondPermission",
    "app.revoke",
    "app.secrets.dismiss",
    "app.secrets.forget",
    "app.secrets.list",
    "app.secrets.provide",
    "app.secrets.request",
    "app.session.close",
    "app.session.grantPath",
    "app.session.open",
    "app.storage.delete",
    "app.storage.get",
    "app.storage.list",
    "app.storage.set",
    "app.uninstall",
    "app.workspaces.get",
    "app.workspaces.list",
    "client.list",
    "cloudMachines.configure",
    "cloudMachines.kill",
    "cloudMachines.list",
    "cloudMachines.pause",
    "cloudMachines.remove",
    "comment.add",
    "comment.delete",
    "comment.getThread",
    "comment.list",
    "comment.resolveThread",
    "comment.respond",
    "crossWorkspace.listNotes",
    "crossWorkspace.listSiblings",
    "crossWorkspace.readNote",
    "debug.sampleStacks",
    "desktop.getState",
    "desktop.pushFrame",
    "desktop.respondPermission",
    "desktop.revoke",
    "desktop.setPermission",
    "discussion.conversations",
    "discussion.delete",
    "discussion.list",
    "discussion.react",
    "discussion.recipients",
    "discussion.rename",
    "discussion.retryAgent",
    "discussion.send",
    "discussion.stopAgent",
    "event.agentActivity",
    "event.query",
    "event.workspaceSummary",
    "executor.invite.create",
    "executor.list",
    "executor.mint",
    "executor.revoke",
    "file-tracking.getAgentLocks",
    "file-tracking.getChanges",
    "file-tracking.loadCommits",
    "file-tracking.stage",
    "file-tracking.unstage",
    "file.attachmentUpload.abort",
    "file.attachmentUpload.begin",
    "file.attachmentUpload.chunk",
    "file.attachmentUpload.commit",
    "file.delete",
    "file.exists",
    "file.getAttachmentInfo",
    "file.list",
    "file.mkdir",
    "file.placeAttachment",
    "file.read",
    "file.readChunk",
    "file.rename",
    "file.stat",
    "file.tree",
    "file.write",
    "git.agentCommit",
    "git.branchDiff",
    "git.branchStatus",
    "git.changes",
    "git.checkMergeConflicts",
    "git.checkoutBranch",
    "git.clone",
    "git.commitDetails",
    "git.commits",
    "git.createBranch",
    "git.diffs",
    "git.discard",
    "git.fetch",
    "git.getBranches",
    "git.getConfig",
    "git.getRemoteUrl",
    "git.numstat",
    "git.pull",
    "git.push",
    "git.removeLockFile",
    "git.renameBranch",
    "git.showFile",
    "git.showFileChunk",
    "git.stage",
    "git.stageHunk",
    "git.status",
    "git.unstage",
    "git.unstageHunk",
    "gitRoot.list",
    "github.authStatus",
    "github.branches.list",
    "github.branches.listCached",
    "github.cancelAuth",
    "github.connect",
    "github.getReviewThreads",
    "github.getUser",
    "github.identityProof.create",
    "github.identityProof.delete",
    "github.issues.get",
    "github.issues.list",
    "github.issues.search",
    "github.listReviewComments",
    "github.pulls.checks",
    "github.pulls.create",
    "github.pulls.files",
    "github.pulls.get",
    "github.pulls.list",
    "github.pulls.merge",
    "github.pulls.reviews",
    "github.pulls.search",
    "github.pulls.updateBranch",
    "github.relatedRepos.list",
    "github.replyReviewComment",
    "github.repoConfig.get",
    "github.repos.create",
    "github.repos.get",
    "github.repos.list",
    "github.repos.owners",
    "github.repos.search",
    "github.resolveThread",
    "github.revoke",
    "github.unresolveThread",
    "github.users.search",
    "hook.cancel",
    "hook.list",
    "hook.runNow",
    "host.executionContext",
    "host.invite.list",
    "host.invite.revoke",
    "host.invite.searchAccounts",
    "host.members.list",
    "host.members.remove",
    "identity.authStatus",
    "identity.cancelAuth",
    "identity.connect",
    "identity.getUser",
    "identity.revoke",
    "identity.select",
    "input.autocomplete",
    "linear.authStatus",
    "linear.createIssue",
    "linear.getIssue",
    "linear.listIssues",
    "linear.listLabels",
    "linear.listProjects",
    "linear.listTeams",
    "linear.listWorkflowStates",
    "linear.searchIssues",
    "linear.updateIssue",
    "linear.viewer",
    "mcp.elicitation.list",
    "mcp.elicitation.respond",
    "mcp.events.cancel",
    "mcp.events.list",
    "mcp.oauth.delete",
    "mcp.oauth.get",
    "mcp.oauth.list",
    "mcp.oauth.set",
    "mcp.servers.create",
    "mcp.servers.delete",
    "mcp.servers.getStatus",
    "mcp.servers.list",
    "mcp.servers.restart",
    "mcp.servers.toggle",
    "mcp.servers.update",
    "mcp.testConnection",
    "media.mintTicket",
    "metrics.getAgentStats",
    "models.list",
    "note.add",
    "note.create",
    "note.delete",
    "note.edit",
    "note.editLines",
    "note.get",
    "note.getVersion",
    "note.lineAttribution.computeNow",
    "note.lineAttribution.load",
    "note.list",
    "note.listTasks",
    "note.listVersions",
    "note.move",
    "note.readAsset",
    "note.readAssetChunk",
    "note.restoreVersion",
    "note.saveAsset",
    "note.setContent",
    "note.update",
    "note.updateMetadata",
    "plugin.install",
    "plugin.list",
    "plugin.toggle",
    "plugin.uninstall",
    "plugin.update",
    "pr.refresh",
    "prMonitor.cancel",
    "prMonitor.flush",
    "prMonitor.list",
    "presence.snapshot",
    "primitive.addAgentAction",
    "primitive.addCli",
    "primitive.addPatch",
    "primitive.addReference",
    "principal.list",
    "principal.me",
    "principal.revokeSelf",
    "providers.authFlow.cancel",
    "providers.authFlow.deliverCallback",
    "providers.authFlow.start",
    "providers.authFlow.status",
    "providers.authFlow.submitCode",
    "providers.catalog",
    "providers.profiles.create",
    "providers.profiles.delete",
    "providers.profiles.list",
    "providers.profiles.reorder",
    "providers.profiles.update",
    "providers.profiles.updateDefault",
    "push.createLink",
    "push.revokeLink",
    "push.status",
    "remoteLinkTraffic.snapshot",
    "remoteLinkTraffic.start",
    "remoteLinkTraffic.stop",
    "remoteMachines.add",
    "remoteMachines.backendInfo",
    "remoteMachines.claim",
    "remoteMachines.list",
    "remoteMachines.models",
    "remoteMachines.order",
    "remoteMachines.refresh",
    "remoteMachines.remove",
    "remoteMachines.setOrder",
    "remoteMachines.setRole",
    "remoteMachines.setStrategy",
    "remoteMachines.transferExport",
    "remoteMachines.transferImport",
    "repo.list",
    "repo.remove",
    "repo.warmCache",
    "repoConfig.ensureDir",
    "repoConfig.get",
    "repoConfig.has",
    "repoConfig.save",
    "rules.get",
    "rules.list",
    "rules.update",
    "savedHosts.exportSecrets",
    "savedHosts.list",
    "savedHosts.remove",
    "savedHosts.upsert",
    "script.archive",
    "script.create",
    "script.get",
    "script.list",
    "script.output",
    "script.remove",
    "script.restart",
    "script.restore",
    "script.run",
    "script.start",
    "script.status",
    "script.stop",
    "scriptMonitor.cancel",
    "scriptMonitor.cancelRun",
    "scriptMonitor.get",
    "scriptMonitor.list",
    "search.cancel",
    "search.codebase",
    "search.events",
    "search.fileNames",
    "search.inFiles",
    "search.messages",
    "search.notes",
    "secret.dismiss",
    "secret.forget",
    "secret.list",
    "secret.provide",
    "sentry.assignIssue",
    "sentry.authStatus",
    "sentry.getIssue",
    "sentry.ignoreIssue",
    "sentry.listIssues",
    "sentry.listProjects",
    "sentry.resolveIssue",
    "sentry.searchIssues",
    "settings.get",
    "settings.list",
    "settings.reset",
    "settings.update",
    "skill.list",
    "skill.read",
    "sourceControl.authStatus",
    "sourceControl.cancelAuth",
    "sourceControl.checkout.branches",
    "sourceControl.checkout.capture",
    "sourceControl.checkout.createProject",
    "sourceControl.checkout.namespaces",
    "sourceControl.checkout.project",
    "sourceControl.checkout.projects",
    "sourceControl.checkout.release",
    "sourceControl.checkout.repoConfig",
    "sourceControl.checkout.warm",
    "sourceControl.connect",
    "sourceControl.getUser",
    "sourceControl.gitlab.childGit.get",
    "sourceControl.gitlab.childGit.set",
    "sourceControl.identityProof.create",
    "sourceControl.identityProof.delete",
    "sourceControl.read.capture",
    "sourceControl.read.captureScoped",
    "sourceControl.read.detail",
    "sourceControl.read.detailScoped",
    "sourceControl.read.discussions",
    "sourceControl.read.list",
    "sourceControl.read.release",
    "sourceControl.read.releaseScoped",
    "sourceControl.read.resolveKnownRepository",
    "sourceControl.revoke",
    "specialist.create",
    "specialist.delete",
    "specialist.edit",
    "specialist.get",
    "specialist.list",
    "stats.getRateHistory",
    "stats.getUsage",
    "storage.delete",
    "storage.runCleanup",
    "storage.scan",
    "storage.status",
    "system.capabilities",
    "task.assignAgent",
    "task.convertBlocks",
    "task.createPrerequisite",
    "task.get",
    "task.getMyTask",
    "task.linkAgent",
    "task.list",
    "task.listAgentLinks",
    "task.markAsTask",
    "task.removeAgentFromAllTasks",
    "task.setRelations",
    "task.unlinkAgent",
    "task.update",
    "task.updateNoteStatus",
    "task.updateStatus",
    "terminal.create",
    "terminal.getBuffer",
    "terminal.kill",
    "terminal.list",
    "terminal.readOutput",
    "terminal.resize",
    "terminal.targets",
    "terminal.write",
    "unsloth.status",
    "unsloth.stop",
    "voice.getWorkspaceVocabulary",
    "voice.transcribe",
    "voice.whisperModels.delete",
    "voice.whisperModels.download",
    "voice.whisperModels.list",
    "workspace.archive",
    "workspace.cancelDelete",
    "workspace.cleanup",
    "workspace.create",
    "workspace.delete",
    "workspace.detectProjectType",
    "workspace.diskUsage",
    "workspace.dismissAttention",
    "workspace.export.abort",
    "workspace.export.finalize",
    "workspace.export.read",
    "workspace.export.start",
    "workspace.findByPullRequest",
    "workspace.findRepositories",
    "workspace.generateSetupScript",
    "workspace.get",
    "workspace.getAutoCommit",
    "workspace.getContext",
    "workspace.getPrimaryClient",
    "workspace.getSetupScript",
    "workspace.getTokenUsage",
    "workspace.getUiContext",
    "workspace.import.abort",
    "workspace.import.begin",
    "workspace.import.chunk",
    "workspace.import.commit",
    "workspace.initializeRepository",
    "workspace.invite.list",
    "workspace.invite.revoke",
    "workspace.list",
    "workspace.listPullRequests",
    "workspace.localChanges",
    "workspace.markSeen",
    "workspace.members.add",
    "workspace.members.leave",
    "workspace.members.list",
    "workspace.members.remove",
    "workspace.members.setRole",
    "workspace.repositoryContext",
    "workspace.repositoryContext.capture",
    "workspace.repositoryContext.release",
    "workspace.repositorySelection.capture",
    "workspace.repositorySelection.reconcile",
    "workspace.repositorySelection.release",
    "workspace.repositorySelection.reset",
    "workspace.repositorySelection.save",
    "workspace.restore",
    "workspace.retire",
    "workspace.saveSetupScript",
    "workspace.setAutoCommit",
    "workspace.setHome",
    "workspace.setPrimaryClient",
    "workspace.transfer.plan",
    "workspace.unarchive",
    "workspace.update",
    "workspace.updateContext",
    "workspace.updateUiContext",
];

/// Method aliases (wire-accepted → canonical).
///
/// Runtime (not test-only): the collaborator allowlist, member allowlist,
/// request-role, retired-gate, node-mode, and replica-gate lookups all
/// canonicalise through this table so an alias can never bypass the
/// classification of its canonical method.
pub(crate) const METHOD_ALIASES: &[(&str, &str)] = &[
    ("workspace.getBrowserClient", "workspace.getPrimaryClient"),
    ("workspace.setBrowserClient", "workspace.setPrimaryClient"),
];

/// The canonical spelling of `method`: the alias target when `method` is in
/// [`METHOD_ALIASES`], otherwise `method` itself.
#[must_use]
pub(crate) fn canonical_method(method: &str) -> &str {
    METHOD_ALIASES
        .iter()
        .find(|(alias, _)| *alias == method)
        .map_or(method, |(_, canonical)| canonical)
}

/// Fast-path methods (intercepted before `router::dispatch`).
///
/// These 56 methods are handled by dedicated fast-path modules (`events.rs`,
/// `client.rs`, `drafts.rs`, `browser.rs`, `host.rs`, `control.rs`,
/// `pairing.rs`, `server.rs`, `invite.rs`, `presence.rs`) before reaching the main router. They share the same JSON-RPC
/// envelope validation but are dispatched earlier in the connection task for
/// performance or to access per-connection state (e.g., `client_id` binding for
/// drafts and the host-only `browser.*Tab*` registry reports).
pub(crate) const FASTPATH_METHODS: &[&str] = &[
    "agent.workers.subscribe",
    "app.session.attach",
    "backends.report",
    "browser.closeTab",
    "browser.exec",
    "browser.listTabs",
    "browser.navigateTab",
    "browser.removeTab",
    "browser.syncTabs",
    "browser.upsertTab",
    "client.hello",
    "drafts.clear",
    "drafts.get",
    "drafts.set",
    "events.fence",
    "events.subscribe",
    "events.unsubscribe",
    "host.checkAuggie",
    "host.checkGh",
    "host.checkGit",
    "host.checkNode",
    "host.createDirectory",
    "host.directoryStatus",
    "host.env",
    "host.exec",
    "host.execStream",
    "host.execStream.cancel",
    "host.execStream.write",
    "host.findApp",
    "host.findBinary",
    "host.invite.create",
    "host.listDirectory",
    "host.listInstalledEditors",
    "host.openInEditor",
    "host.prepareProviderAdapters",
    "host.providerAuthStatus",
    "host.providerDiscovery",
    "host.providerTestPrompt",
    "host.status",
    "host.toolAvailability",
    "invite.accept",
    "invite.challenge",
    "invite.inspect",
    "invite.prove",
    "note.presence.update",
    "pairing.getInfo",
    "pairing.getSelfInfo",
    "presence.update",
    "server.pairingInfo",
    "server.rotateToken",
    "system.gitCredential",
    "system.requestUpdate",
    "system.shutdown",
    "system.startupStatus",
    "system.status",
    "workspace.invite.create",
];

/// Subscription-channel fast-path methods handled by `subscriptions::classify`.
///
/// Verified against `subscriptions.rs` by `catalog::tests::subscription_channel_methods_match_actual_source`.
pub(crate) const SUBSCRIPTION_CHANNEL_METHODS: &[&str] = &[
    "agent.subscribe",
    "agent.unsubscribe",
    "chat.subscribe",
    "chat.unsubscribe",
    "comment.subscribe",
    "comment.unsubscribe",
    "note.presence.subscribe",
    "note.presence.unsubscribe",
    "note.subscribe",
    "note.unsubscribe",
    "presence.focus.subscribe",
    "presence.focus.unsubscribe",
    "task.subscribe",
    "task.unsubscribe",
    "workspace.subscribe",
    "workspace.unsubscribe",
];

/// Server→client notifications.
///
/// These are unsolicited notifications sent from the daemon to connected clients
/// (no request `id`). `events.event` is the sole notification in protocol v2.0.
#[cfg(test)]
pub(crate) const NOTIFICATIONS: &[&str] = &[
    "accept-changes.retired",
    "events.event",
    "events.lost",
    "sourceControl.read.retired",
    "sourceControl.read.invalidated",
    "workspace.repositoryContext.retired",
    "workspace.repositorySelection.retired",
];

/// Client-served reverse RPCs (dispatched with `id: "rev-<n>"`).
///
/// These methods are client-callable triggers whose real work happens on the
/// connected frontend. The daemon validates the envelope, then dispatches a
/// reverse RPC back to the client with a synthetic `rev-<n>` request id and
/// echoes the client's result back to the original caller.
pub(crate) const REVERSE_METHODS: &[&str] = &[
    "backends.relayCall",
    "browser.exec",
    "desktop.control",
    "host.openExternal",
    "host.openInEditor",
    "host.pickApplication",
];

/// Methods a connection bound to a **non-administrator** principal may call
/// (multiplayer w3, default-deny). Every inbound method is canonicalised via
/// [`METHOD_ALIASES`] and looked up here in `conn::process_frame` before any
/// classify or dispatch path; a miss is refused with [`FORBIDDEN_ERROR_CODE`].
///
/// Each entry is `(canonical method, vetting note)`: what it reads or
/// mutates, why a guest needs it, and why it cannot reach the host or another
/// workspace. The list is the Read + Steer & edit classes of the capability
/// matrix plus the client-boot / per-client set the desktop needs to connect
/// and render, and the guest lifecycle. Per-workspace membership is enforced
/// in the service layer on top of this gate; this list only says which
/// methods a guest may *attempt*.
///
/// Owner-only by design (never listed): every `host.*` method but the two
/// display probes, `browser.*`, `forward.*`, `terminal.*`, script definition writes,
/// `github.*` / `linear.*` / `sentry.*` / `voice.*` (act with the primary
/// user's third-party credentials), `settings.*`, `repo.*`, `mcp.*`,
/// `server.*` / `pairing.*` / `system.*` (except `system.capabilities` and
/// `system.status`, the latter served as the guest-safe projection
/// `control::collaborator_status_json` rather than the administrator's
/// snapshot),
/// `workspace.create` / `git.clone` (arbitrary host paths), agent delegation
/// (`agent.delegate` / `agent.wakeOrCreate`), agent / hook /
/// PR-monitor deletion, and `agent.replaceMessages` — it persists
/// client-supplied user rows verbatim, so a non-owner could forge
/// `fromPrincipalId` attribution; collaborators keep
/// `agent.editAndRegenerate` for the edit flow. The golden
/// `tests/goldens/method_access.txt` freezes every method's guest class, so a
/// new method shows up refused in review and an allowlist change shows up as
/// a changed row. Manager-only creation and saved-script operations
/// are admitted here and checked against current workspace roles in services.
pub const COLLABORATOR_METHODS: &[(&str, &str)] = &[
    ("agent.appendMessage", "Steer: appends a row to a workspace agent conversation; the caller's principal is stamped on user rows and, for a collaborator member, a user row's content carries the sender preamble (other roles byte-identical). Workspace-scoped, no host reach."),
    ("agent.cancelSubscriptions", "Steer: cancels an agent's own event subscriptions / delegation groups. Agent-scoped bookkeeping, no host reach."),
    ("agent.compact", "Steer: compacts an agent's context, then sends an optional message; same callers as agent.sendMessage. Writes a compaction notice row."),
    ("agent.create", "Manager: creates agents with workspace-scoped configuration; services check the durable role and reject protected overrides."),
    ("agent.dismissQuestions", "Steer: dismisses an agent's pending structured questions. Agent-scoped state only."),
    ("agent.editAndRegenerate", "Steer: edits a user message and regenerates from it; the edited content carries the collaborator sender preamble. Conversation write, workspace-scoped."),
    ("agent.editQueuedMessage", "Steer: edits a queued message; a collaborator's edit of a human-authored entry carries the sender preamble. Intentional exception: a collaborator's edit of an agent-authored (A2A / automatic) entry is NOT preambled — its sender stays the originating agent's header and the edit is recorded by the principal stamp. Queue write, agent-scoped."),
    ("agent.get", "Read: one agent record. Workspace-scoped."),
    ("agent.getCondensedGroup", "Read: lazy expansion of one condensed timeline update group or omitted reply range. Same scope as getConversation."),
    ("agent.getCondensedTimeline", "Read: one paginated condensed timeline page for an agent. Same scope as getConversation."),
    ("agent.getConversation", "Read: an agent's transcript page. Workspace-scoped; tool bodies are the agent's own output."),
    ("agent.getCreationPreferences", "Read: workspace-scoped manual specialist preference; membership checked by services."),
    ("agent.getMessageBlock", "Read: one full content block of a transcript message. Same scope as getConversation."),
    ("agent.getModels", "Read: the model options an agent may switch to. Provider catalog projection, no credentials."),
    ("agent.getQueue", "Read: an agent's pending message queue. Agent-scoped."),
    ("agent.getSession", "Read: an agent's ACP session summary. Agent-scoped."),
    ("agent.getSessionStats", "Read: token/turn counters for one agent. Usage read."),
    ("agent.getSubscriptions", "Read: an agent's active event subscriptions. Agent-scoped."),
    ("agent.handOff", "Steer: creates a successor agent with a first message, moves PR monitors, watches and task to it, and retires the source. Agent lifecycle."),
    ("agent.list", "Read: agents of a workspace. Membership-filtered in the service layer."),
    ("agent.listActive", "Read: active agents across visible workspaces. Membership-filtered in the service layer."),
    ("agent.listInterrupted", "Read: agents interrupted by a daemon restart. Membership-filtered in the service layer."),
    ("agent.listUserMessages", "Read: the user rows of a conversation (prompt history). Workspace-scoped."),
    ("agent.markSeen", "Steer: clears an agent's unseen marker. Per-agent UI state."),
    ("agent.pendingPermissions", "Read: an agent's outstanding ACP permission prompts. Agent-scoped."),
    ("agent.queueMessage", "Steer: queues a message for an agent; stamped with the caller's principal and, for a collaborator member, prefixed with the sender preamble."),
    ("agent.removeQueuedMessage", "Steer: retracts a queued message. Queue write, agent-scoped."),
    ("agent.rename", "Steer: renames an agent session. Metadata write."),
    ("agent.resolveInterrupted", "Steer: resumes or dismisses an interrupted agent. Agent lifecycle, no host reach."),
    ("agent.respondPermission", "Steer: answers an agent's ACP permission prompt. The agent already acts with the owner's capabilities; this only unblocks it."),
    ("agent.restore", "Steer: restores a retired agent. Agent lifecycle."),
    ("agent.retire", "Steer: retires an agent and stops its running work. Agent lifecycle."),
    ("agent.retry", "Steer: retries a failed turn. Agent lifecycle."),
    ("agent.sendMessage", "Steer: sends a message to an agent; stamped with the caller's principal and, for a collaborator member, the content the model sees is prefixed with the sender preamble naming the guest (decided: agent.send* allowed)."),
    ("agent.sendQueuedMessageNow", "Steer: promotes a queued message. Queue write, agent-scoped."),
    ("agent.sendQueuedMessagesNow", "Steer: sends a visible ready queue snapshot as one batch. Queue write, agent-scoped."),
    ("agent.sendToTask", "Steer: messages the agent assigned to a task note. Same as sendMessage, sender preamble included."),
    ("agent.setGoal", "Steer: sets or removes an agent's conversation goal; same callers as agent.sendMessage. Writes a notice row stamped with the caller's principal."),
    ("agent.setModel", "Steer: switches an agent's model among the catalog (decided: allowed). No credential access."),
    ("agent.stop", "Steer: stops an agent turn (decided: allowed)."),
    ("agent.subscribe", "Client boot: subscribes to an agent's events (fast path when no eventTypes). Delivery is narrowed by the collaborator event allowlist."),
    ("agent.summary", "Read: a short summary of an agent's work. Workspace-scoped."),
    ("agent.unsubscribe", "Client boot: drops an agent subscription."),
    ("agent.update", "Steer: updates agent metadata (name, background flag). No host reach."),
    ("agent.workers.list", "Read: provider-reported background worker snapshot of an agent (§5.5b); task labels (a shell label may be its command line, already visible in the transcript) and states, no output or output paths. Workspace-scoped."),
    ("agent.workers.stop", "Steer: asks the provider to stop one background worker of an agent, like agent.stop for a turn (§5.5b). Agent-scoped, no host reach."),
    ("agent.workers.subscribe", "Read: per-connection channel of complete agent.workers.list snapshots (§5.5b). Same scope as agent.workers.list."),
    ("browser.closeTab", "Guest browser tabs (guestBrowserTabs: 1): a guest closes only a tab its own hello'd client hosts; the transport checks the row, services recheck membership of a live workspace. Host members keep full access (MEMBER_METHODS)."),
    ("browser.listTabs", "Guest browser tabs: reads the open tabs of a workspace the guest is a current member of (live workspace, checked in services); `hosted: true` lists only its own client's rows. Tab URLs and titles, no page content."),
    ("browser.navigateTab", "Guest browser tabs: navigates a tab of a member workspace; another client's tab only to an http(s) URL whose host is not loopback, or a loopback port a service of the workspace serves to guests (the guest preview rule, checked in services). file:, intent:, javascript: and other loopback ports are refused."),
    ("browser.removeTab", "Guest browser tabs: reports its own client's tab closed; the store refuses another host's row and services check membership."),
    ("browser.syncTabs", "Guest browser tabs: reconciles only its own client's rows (host = the connection's hello'd id); rows of non-member workspaces come back as drop, other clients' rows are never touched."),
    ("browser.upsertTab", "Guest browser tabs: reports its own client's tab in a member workspace; guest rows are navigation-only and never agent-claimed, so agents never drive a browser through a guest. browser.exec stays refused."),
    ("chat.subscribe", "Client boot: the chat channel fast path the desktop renders conversations from. Workspace-scoped; delivery narrowed by the event allowlist."),
    ("chat.unsubscribe", "Client boot: drops a chat channel subscription."),
    ("client.hello", "Client boot: binds logical device metadata. The principal comes only from admission; roster visibility and browser hosting authority are independent."),
    ("client.list", "Read: authenticated devices. Owner/member see the host roster; guests see only their own principal's devices."),
    ("comment.add", "Edit: anchors a comment on a note; actor recorded. Note-scoped."),
    ("comment.delete", "Edit: deletes one comment. Note-scoped."),
    ("comment.getThread", "Read: one comment thread. Note-scoped."),
    ("comment.list", "Read: comment threads of a note. Note-scoped."),
    ("comment.resolveThread", "Edit: resolves a comment thread. Note-scoped."),
    ("comment.respond", "Edit: replies in a comment thread; actor recorded. Note-scoped."),
    ("comment.subscribe", "Client boot: comment channel fast path. Note/workspace-scoped."),
    ("comment.unsubscribe", "Client boot: drops a comment channel subscription."),
    ("crossWorkspace.listNotes", "Read: notes of a sibling workspace. Membership-filtered in the service layer."),
    ("crossWorkspace.listSiblings", "Read: sibling workspaces sharing the repo. Membership-filtered in the service layer."),
    ("crossWorkspace.readNote", "Read: a sibling workspace note. Membership-filtered in the service layer."),
    ("desktop.revoke", "Release/report only: current workspace access and the retained granting principal/Stop credential are checked by the service; never grants execution."),
    ("discussion.conversations", "Read: bounded participant or explicitly granted agent conversation discovery."),
    ("discussion.delete", "Write: delete a workspace-wide discussion; workspace owner only."),
    ("discussion.list", "Read: bounded discussion history; human participation or explicit agent grant required."),
    ("discussion.react", "Write: set an authenticated participant reaction; human-only, idempotent desired state."),
    ("discussion.recipients", "Read: bounded effective workspace member picker for human conversations."),
    ("discussion.rename", "Write: rename a workspace-wide discussion; workspace owner or manager only."),
    ("discussion.retryAgent", "Write: retry a failed or stopped addressed invocation once; human participant only."),
    ("discussion.send", "Write: authenticated discussion message; explicit agent recipients only, caller-stamped author."),
    ("discussion.stopAgent", "Write: stop only the addressed discussion invocation; human participant only."),
    ("drafts.clear", "Per-client: clears the caller's own draft. Keyed by the connection's principal-scoped client id."),
    ("drafts.get", "Per-client: reads the caller's own draft. Keyed by the connection's principal-scoped client id."),
    ("drafts.set", "Per-client: saves the caller's own draft. Keyed by the connection's principal-scoped client id."),
    ("event.agentActivity", "Read: durable event log for an agent. Rows are narrowed by the collaborator event allowlist."),
    ("event.query", "Read: durable event query. Rows are narrowed by the collaborator event allowlist."),
    ("event.workspaceSummary", "Read: aggregated workspace activity. Built from allowlisted event rows only."),
    ("events.fence", "Recovery: drains all admitted subscription tails before an authoritative read."),
    ("events.subscribe", "Client boot: the general event bus subscription. Non-administrator filters are narrowed to the collaborator event allowlist at fan-out."),
    ("events.unsubscribe", "Client boot: drops an event bus subscription."),
    ("file.attachmentUpload.abort", "Edit: aborts a chat attachment upload. Attachment store under the workspace, no arbitrary host path."),
    ("file.attachmentUpload.begin", "Edit: starts a chat attachment upload into the workspace attachment store."),
    ("file.attachmentUpload.chunk", "Edit: appends a chunk to an in-flight attachment upload."),
    ("file.attachmentUpload.commit", "Edit: finalises an attachment upload."),
    ("file.delete", "Edit: deletes a repo file. Path is confined to the workspace root by the service layer."),
    ("file.exists", "Read: repo path existence. Workspace-root confined."),
    ("file.getAttachmentInfo", "Read: metadata of a chat attachment. Workspace attachment store."),
    ("file.list", "Read: repo directory listing. Workspace-root confined."),
    ("file.mkdir", "Edit: creates a repo directory. Workspace-root confined."),
    ("file.placeAttachment", "Edit: places an attachment into the workspace. The destination is workspace-root confined; the host-path `sourcePath` arm requires host execution in services, so guests attach inline `data` only."),
    ("file.read", "Read: a repo file. Confined to the workspace or selected registered root."),
    ("file.readChunk", "Read: a byte range of a repo file. Confined to the workspace or selected registered root."),
    ("file.rename", "Edit: renames a repo path. Both ends workspace-root confined."),
    ("file.stat", "Read: repo path metadata. Workspace-root confined."),
    ("file.tree", "Read: repo tree listing. Workspace-root confined."),
    ("file.write", "Edit: writes a repo file. Workspace-root confined."),
    ("git.branchDiff", "Read: diff between branches of the workspace repo."),
    ("git.branchStatus", "Read: ahead/behind status of the workspace branch."),
    ("git.changes", "Read: working-tree change list."),
    ("git.checkMergeConflicts", "Read: merge-conflict probe against a base ref."),
    ("git.checkoutBranch", "Edit: checks out a branch in the workspace worktree (git write family, decided)."),
    ("git.commitDetails", "Read: one commit's metadata and files."),
    ("git.commits", "Read: commit log of the workspace repo (alias git.log canonicalises here)."),
    ("git.createBranch", "Edit: creates a branch (git write family, decided)."),
    ("git.diffs", "Read: working-tree diffs (alias git.diff canonicalises here)."),
    ("git.discard", "Edit: discards working-tree changes (git write family, decided)."),
    ("git.fetch", "Edit: fetches with the primary user's credentials under the trust model (decided)."),
    ("git.getBranches", "Read: local and remote branch names."),
    ("git.getConfig", "Read: a git config value of the workspace repo (identity used for commits). No secret material; credentials live in the askpass helper, not git config."),
    ("git.getRemoteUrl", "Read: the workspace remote URL."),
    ("git.numstat", "Read: per-file change counts."),
    ("git.pull", "Edit: pulls with the primary user's credentials under the trust model (decided)."),
    ("git.push", "Edit: pushes with the primary user's token under the trust model (decided)."),
    ("git.removeLockFile", "Edit: removes a stale index.lock inside the workspace .git (git write family, decided)."),
    ("git.renameBranch", "Edit: renames a branch (git write family, decided)."),
    ("git.showFile", "Read: a file at a ref."),
    ("git.showFileChunk", "Read: a byte range of a file at a ref."),
    ("git.stage", "Edit: stages paths (git write family, decided)."),
    ("git.stageHunk", "Edit: stages a hunk (git write family, decided)."),
    ("git.status", "Read: porcelain status."),
    ("git.unstage", "Edit: unstages paths (git write family, decided)."),
    ("git.unstageHunk", "Edit: unstages a hunk (git write family, decided)."),
    ("gitRoot.list", "Read: the workspace's registered secondary git roots (branch read live). Workspace-scoped registry, no host scan."),
    ("hook.list", "Read: background hooks of the workspace with their scripts and state. Read only; run/cancel stay owner-only."),
    ("host.status", "Client boot: OS / hostname / display probe the desktop needs to render locality. The one host.* read that reveals no path and runs nothing (matrix exception)."),
    ("host.toolAvailability", "Client boot: which optional host tools are installed (booleans only). Matrix exception alongside host.status."),
    ("media.mintTicket", "Read: mints a short-lived signed HTTP media streaming ticket for a workspace file or note asset."),
    ("metrics.getAgentStats", "Read: usage counters of one agent. Usage/stats read."),
    ("models.list", "Client boot: the provider/model catalog the composer renders. No credentials in the payload."),
    ("note.add", "Edit: appends to a note; actor recorded. Workspace-scoped."),
    ("note.create", "Edit: creates a note. Workspace-scoped."),
    ("note.delete", "Edit: deletes a note. Workspace-scoped."),
    ("note.edit", "Edit: surgical text replacement in a note."),
    ("note.editLines", "Edit: line-range replacement in a note."),
    ("note.get", "Read: one note."),
    ("note.getVersion", "Read: one note revision."),
    ("note.lineAttribution.computeNow", "Read: forces the per-line attribution computation for a note (derived data, no host reach)."),
    ("note.lineAttribution.load", "Read: per-line attribution of a note."),
    ("note.list", "Read: notes of a workspace."),
    ("note.listTasks", "Read: checkbox tasks of a note."),
    ("note.listVersions", "Read: revision list of a note."),
    ("note.move", "Edit: nests or un-nests a note under another note."),
    ("note.presence.subscribe", "Presence: per-note viewer channel fast path; member-gated join, snapshot + transient joined/updated/left deltas of profile fields already exposed by workspace.members.list plus a caret position."),
    ("note.presence.unsubscribe", "Presence: drops a note presence subscription (releases the viewer lease)."),
    ("note.presence.update", "Presence: the caller's own caret on a note it is subscribed to; coalesced daemon-side, never persisted."),
    ("note.readAsset", "Read: a note asset (image/video) from the workspace asset store."),
    ("note.readAssetChunk", "Read: a byte range of a note asset from the workspace asset store."),
    ("note.restoreVersion", "Edit: restores a note revision."),
    ("note.saveAsset", "Edit: stores a note asset in the workspace asset store."),
    ("note.setContent", "Edit: full-content note write (three-way merged on a stale rev)."),
    ("note.subscribe", "Client boot: note channel fast path."),
    ("note.unsubscribe", "Client boot: drops a note channel subscription."),
    ("note.update", "Edit: versioned note write (content or metadata)."),
    ("note.updateMetadata", "Edit: note title/tags."),
    ("pairing.getSelfInfo", "Personal pairing: revalidate and return only this connection's admitted bearer and current principal; no credential or authority override."),
    ("pr.refresh", "Read+: re-fetches the workspace's PR (owner/repo/number from the workspace record, no caller-controlled target) with the primary user's GitHub quota (decided) and persists the badge state on the workspace — the trio's only write."),
    ("prMonitor.list", "Read: PR monitors of the workspace. Cancel/flush stay owner-only."),
    ("presence.focus.subscribe", "Caller-authorized per-person focus channel; source and destinations require current effective membership."),
    ("presence.focus.unsubscribe", "Drops a connection-local focus subscription."),
    ("presence.snapshot", "Presence: the current online roster of a member workspace (the presence:changed payload on demand); ephemeral read, no host reach."),
    ("presence.update", "Presence: the connection's own focus set and typing target, member workspaces only; transient, never persisted. Returns the connection's opaque typing source handle."),
    ("primitive.addAgentAction", "Edit: adds an agent-action block to a note. Note content only."),
    ("primitive.addCli", "Edit: adds a CLI block to a note. Note content only; nothing runs."),
    ("primitive.addPatch", "Edit: adds a patch block to a note. Note content only; nothing applies."),
    ("primitive.addReference", "Edit: adds a code-reference block to a note. Note content only."),
    ("principal.me", "Guest lifecycle: the caller's own principal record and role."),
    ("principal.revokeSelf", "Guest lifecycle: the caller revokes its OWN credentials and leaves its workspaces; the administrator is refused in the service layer. Self-directed only, no target parameter."),
    ("providers.catalog", "Client boot: static provider catalog for the composer. No credentials."),
    ("push.createLink", "Host member+: mints a one-time push relay link token for the caller's own phone; services refuse guests and agents. The link shows every ordinary workspace, which members already see."),
    ("push.revokeLink", "Host member+: unlinks the caller's own phones at the push relay; self-directed only, no target parameter."),
    ("push.status", "Host member+: whether the push relay is on and the caller's own phone is linked."),
    ("rules.get", "Read: only the global base-system-prompt override for a currently admitted guest; services recheck durable admission. Other guest rule reads and all writes remain refused."),
    ("script.get", "Manager: operates existing saved scripts in this workspace; services recheck the durable role. No command overrides or PTY input."),
    ("script.list", "Manager: operates existing saved scripts in this workspace; services recheck the durable role. No command overrides or PTY input."),
    ("script.output", "Manager: operates existing saved scripts in this workspace; services recheck the durable role. No command overrides or PTY input."),
    ("script.restart", "Manager: operates existing saved scripts in this workspace; services recheck the durable role. No command overrides or PTY input."),
    ("script.run", "Manager: runs an existing saved script by ID; services recheck its purpose and the durable role; no command overrides."),
    ("script.start", "Manager: operates existing saved scripts in this workspace; services recheck the durable role. No command overrides or PTY input."),
    ("script.status", "Manager: operates existing saved scripts in this workspace; services recheck the durable role. No command overrides or PTY input."),
    ("script.stop", "Manager: operates existing saved scripts in this workspace; services recheck the durable role. No command overrides or PTY input."),
    ("scriptMonitor.get", "Read: selected active script monitor. Workspace membership required."),
    ("scriptMonitor.list", "Read: bounded script monitor rows, optionally filtered to an owner. Workspace membership required."),
    ("search.cancel", "Read: cancels the caller's own search."),
    ("search.codebase", "Read: workspace-scoped code search."),
    ("search.events", "Read: workspace-scoped event search. Rows narrowed by the collaborator event allowlist."),
    ("search.fileNames", "Read: workspace-scoped file-name search."),
    ("search.inFiles", "Read: workspace-scoped content search."),
    ("search.messages", "Read: workspace-scoped chat search."),
    ("search.notes", "Read: workspace-scoped note search."),
    ("secret.dismiss", "Steer: declines an agent's pending secret request (§5.56) and delivers the declined notice through agent.sendMessage's stamping path. Agent-scoped, memory only."),
    ("secret.forget", "Steer: drops one of an agent's memory-held secrets (§5.56). Agent-scoped, memory only, no value returned."),
    ("secret.list", "Read: names of an agent's memory-held secrets and pending/answered requests (§5.56). Never returns a value."),
    ("secret.provide", "Steer: answers an agent's pending secret request (§5.56); the value stays in daemon memory for that agent's ws.host.exec only and is never echoed. The notice goes through agent.sendMessage's stamping path."),
    ("skill.list", "Client boot: available skills for the composer. Names and descriptions only."),
    ("skill.read", "Read: one listed skill's SKILL.md text, opened from the sidebar."),
    ("sourceControl.checkout.branches", "Original native socket and durable target-host Owner/Member; original connection, project, credential and private-cache authority through final delivery."),
    ("sourceControl.checkout.capture", "Pre-workspace acquisition: original native socket and current durable target-host Owner/Member, never guest collaboration authority."),
    ("sourceControl.checkout.createProject", "Original native socket and durable target-host Owner/Member; one project create in a namespace under the original connection and credential; the created project joins the capture."),
    ("sourceControl.checkout.namespaces", "Original native socket and durable target-host Owner/Member; original connection and search-scoped bounded cursor."),
    ("sourceControl.checkout.project", "Original native socket and durable target-host Owner/Member; exact configured instance and target project under original credential continuity."),
    ("sourceControl.checkout.projects", "Original native socket and durable target-host Owner/Member; original connection and search-scoped bounded cursor."),
    ("sourceControl.checkout.release", "Original-socket release only; cannot retire another connection's checkout lease."),
    ("sourceControl.checkout.repoConfig", "Original native checkout binding; fixed configuration at the observed immutable SHA; original caller, project and credential authority through final delivery."),
    ("sourceControl.checkout.warm", "Original native socket and durable target-host Owner/Member; exact selected project/branch/commit and original private-cache authority through installation."),
    ("sourceControl.read.capture", "Read acquisition: original socket, durable host execution and workspace membership; configured nonsecret instance descriptors only."),
    ("sourceControl.read.captureScoped", "Original socket and explicitly admitted context: workspace authority or durable host Owner; original target, query, connection, provider and final delivery fences."),
    ("sourceControl.read.detail", "Read: explicit target in the original resource lifetime, with current durable authority and original managed connection/cache fences."),
    ("sourceControl.read.detailScoped", "Original socket and explicitly admitted context: workspace authority or durable host Owner; original target, query, connection, provider and final delivery fences."),
    ("sourceControl.read.discussions", "Original socket and explicitly admitted context: workspace authority or durable host Owner; original target, query, connection, provider and final delivery fences."),
    ("sourceControl.read.list", "Original socket and explicitly admitted context: workspace authority or durable host Owner; original target, query, connection, provider and final delivery fences."),
    ("sourceControl.read.release", "Release: original socket only, no new read authority or cross-socket lookup."),
    ("sourceControl.read.releaseScoped", "Original socket and explicitly admitted context: workspace authority or durable host Owner; original target, query, connection, provider and final delivery fences."),
    ("specialist.get", "Read: one specialist definition. Create/edit/delete stay daemon administration."),
    ("specialist.list", "Client boot: the specialist catalog the delegate picker renders."),
    ("stats.getRateHistory", "Read: usage rate history. Usage/stats read."),
    ("stats.getUsage", "Read: usage totals. Usage/stats read."),
    ("system.capabilities", "Client boot: the daemon's advertised capability flags. No host detail beyond feature booleans."),
    ("system.status", "Client boot / status panel: the guest-safe projection (control::collaborator_status_json) — running / listen / version / protocol, routing (port, fingerprint, localIps, tcAddress) and host identity (hostname, prettyHostname, os / arch / locality / device), all already disclosed by the invite envelope and server.pairingInfo. Daemon-global counts (clients, agents, busyAgents) and process / disk / watcher telemetry are administrator-only: they aggregate activity outside the caller's member workspaces."),
    ("task.assignAgent", "Edit: assigns an agent to a task note."),
    ("task.convertBlocks", "Edit: converts @@@task blocks into task notes."),
    ("task.createPrerequisite", "Edit: adds a prerequisite task."),
    ("task.get", "Read: one task note."),
    ("task.getMyTask", "Read: a task note with metadata and acceptance criteria."),
    ("task.linkAgent", "Edit: links an agent to a task."),
    ("task.list", "Read: task notes of a workspace."),
    ("task.listAgentLinks", "Read: agent links of a task."),
    ("task.markAsTask", "Edit: converts a note into a task note."),
    ("task.removeAgentFromAllTasks", "Edit: unlinks an agent from every task in the workspace."),
    ("task.setRelations", "Edit: task dependsOn/conflictsWith relations."),
    ("task.subscribe", "Client boot: task channel fast path."),
    ("task.unlinkAgent", "Edit: unlinks an agent from a task."),
    ("task.unsubscribe", "Client boot: drops a task channel subscription."),
    ("task.update", "Edit: one checkbox line; actor recorded."),
    ("task.updateNoteStatus", "Edit: task note lifecycle status; actor recorded."),
    ("task.updateStatus", "Edit: one checkbox status by text; actor recorded."),
    ("workspace.dismissAttention", "Steer: clears a workspace attention marker."),
    ("workspace.findByPullRequest", "Read: the workspaces linked to a PR URL (id/title/archived/linkedAt). Rows the caller is not a member of are filtered in the service layer."),
    ("workspace.get", "Read: one workspace with the caller's role. Non-members are filtered in the service layer."),
    ("workspace.getAutoCommit", "Read: the workspace auto-commit flag. Setting it stays owner-only."),
    ("workspace.getContext", "Read: workspace context items (links/notes the agents see)."),
    ("workspace.getTokenUsage", "Read: token usage of a workspace. Usage read."),
    ("workspace.getUiContext", "Read: the shared per-workspace UI layout state the desktop hydrates."),
    ("workspace.list", "Client boot: the workspaces the caller can see (membership-filtered in the service layer) with myRole."),
    ("workspace.listPullRequests", "Read: paged full merged pull-request pool for one workspace. Non-members are filtered in the service layer."),
    ("workspace.localChanges", "Read: the workspace's local git change summary."),
    ("workspace.markSeen", "Steer: clears the workspace unseen marker."),
    ("workspace.members.leave", "Guest lifecycle: the caller drops its OWN collaborator membership of a workspace; owners cannot leave. Self-directed only, no target parameter; removal of others stays owner-only."),
    ("workspace.members.list", "Read: the membership roster (principal fields + role) of a member workspace. Removal stays owner-only."),
    ("workspace.members.setRole", "Owner: updates a direct guest role; services enforce owner authority and immutable ownership."),
    ("workspace.repositoryContext", "Read: original socket/root lease; durable repository membership is rechecked. Host account metadata remains administrator-only."),
    ("workspace.repositoryContext.capture", "Read acquisition: original socket and workspace/root only; require_member decides durable local inventory permission, never write permission."),
    ("workspace.repositoryContext.release", "Release: only an original socket-owned repository lease; no cross-socket lookup or new authority."),
    ("workspace.repositorySelection.capture", "Original native socket and exact root; durable workspace-manager permission, independent selection admission and receipt checks."),
    ("workspace.repositorySelection.reconcile", "Original native socket and exact root; durable workspace-manager permission, independent selection admission and receipt checks."),
    ("workspace.repositorySelection.release", "Original native socket and exact root; durable workspace-manager permission, independent selection admission and receipt checks."),
    ("workspace.repositorySelection.reset", "Original native socket and exact root; durable workspace-manager permission, independent selection admission and receipt checks."),
    ("workspace.repositorySelection.save", "Original native socket and exact root; durable workspace-manager permission, independent selection admission and receipt checks."),
    ("workspace.subscribe", "Client boot: the workspace channel fast path; rows membership-filtered, removals delivered on unshare."),
    ("workspace.unsubscribe", "Client boot: drops the workspace channel subscription."),
    ("workspace.update", "Steer: title / tags / status message / status image of a member workspace. No path or repository fields."),
    ("workspace.updateContext", "Edit: workspace context items. Note/link references only, no host paths."),
    ("workspace.updateUiContext", "Edit: the shared per-workspace UI layout state. Opaque UI JSON, no host reach."),
];

/// Whether a non-administrator principal may call `method` (alias spellings
/// are canonicalised first). Owner-only fast-path families (`host.*`,
/// `browser.*`, `forward.*`) are simply absent from the allowlist.
#[must_use]
pub(crate) fn collaborator_may_call(method: &str) -> bool {
    static ALLOWED: OnceLock<HashSet<&'static str>> = OnceLock::new();
    ALLOWED
        .get_or_init(|| COLLABORATOR_METHODS.iter().map(|(m, _)| *m).collect())
        .contains(canonical_method(method))
}

/// Intent apps (PROTOCOL §5.60, Labs) — the default-deny allowlist of an
/// app connection at approved level 1 ("Default"). The same inbound
/// chokepoint as [`COLLABORATOR_METHODS`] applies it, before every classify
/// and dispatch path; an app connection is never checked against the
/// collaborator list. Exact names: no alias canonicalisation. Frozen by the
/// golden in `catalog/tests.rs`.
pub const APP_LEVEL1_METHODS: &[&str] = &[
    "app.storage.delete",
    "app.storage.get",
    "app.storage.list",
    "app.storage.set",
    "principal.me",
];

/// Level 2 ("App features"): level 1 plus notifications, model calls and
/// workspace read. The service layer checks the `notifications` / `models` /
/// `workspaceRead` feature grants.
pub const APP_LEVEL2_METHODS: &[&str] = &[
    "app.complete",
    "app.models.list",
    "app.notify",
    "app.storage.delete",
    "app.storage.get",
    "app.storage.list",
    "app.storage.set",
    "app.workspaces.get",
    "app.workspaces.list",
    "principal.me",
];

/// Level 3 ("Full access", M3): level 2 plus the privileged methods. Each
/// also needs its feature and its granted scope, checked by the service.
pub const APP_LEVEL3_METHODS: &[&str] = &[
    "app.complete",
    "app.exec.run",
    "app.fs.delete",
    "app.fs.list",
    "app.fs.mkdir",
    "app.fs.read",
    "app.fs.stat",
    "app.fs.write",
    "app.models.list",
    "app.network.fetch",
    "app.notify",
    "app.secrets.list",
    "app.secrets.request",
    "app.storage.delete",
    "app.storage.get",
    "app.storage.list",
    "app.storage.set",
    "app.workspaces.get",
    "app.workspaces.list",
    "principal.me",
];

/// Whether an app connection bound at `level` may call `method`. Exact
/// match on the raw wire name; any other level (none exist) refuses all.
#[must_use]
pub(crate) fn app_may_call(level: u8, method: &str) -> bool {
    let list = match level {
        1 => APP_LEVEL1_METHODS,
        2 => APP_LEVEL2_METHODS,
        3 => APP_LEVEL3_METHODS,
        _ => return false,
    };
    list.contains(&method)
}

/// Additional workspace management and shared execution methods for current host
/// members. Host/account administration and collaboration credentials stay excluded.
/// Services still validate the referenced workspace, resource and actor; fast paths
/// recheck durable authority. The guest allowlist above is unchanged.
pub(crate) const MEMBER_METHODS: &[&str] = &[
    "accept-changes.addRemote",
    "accept-changes.execute",
    "accept-changes.getStatus",
    "accept-changes.mergePR",
    "accept-changes.prepare",
    "accept-changes.reconcile",
    "accept-changes.release",
    "agent.cancelDelete",
    "agent.completeOnce",
    "agent.delegate",
    "agent.delete",
    "agent.diagnostics",
    "agent.enhancePrompt",
    "agent.resolveProposal",
    "agent.wakeOrCreate",
    "browser.exec",
    "cloudMachines.kill",
    "cloudMachines.list",
    "cloudMachines.pause",
    "desktop.getState",
    "desktop.pushFrame",
    "desktop.respondPermission",
    "desktop.setPermission",
    "file-tracking.getAgentLocks",
    "file-tracking.getChanges",
    "file-tracking.loadCommits",
    "file-tracking.stage",
    "file-tracking.unstage",
    "git.agentCommit",
    "git.clone",
    "github.branches.list",
    "github.branches.listCached",
    "github.getReviewThreads",
    "github.issues.get",
    "github.issues.list",
    "github.issues.search",
    "github.listReviewComments",
    "github.pulls.checks",
    "github.pulls.create",
    "github.pulls.files",
    "github.pulls.get",
    "github.pulls.list",
    "github.pulls.merge",
    "github.pulls.reviews",
    "github.pulls.search",
    "github.pulls.updateBranch",
    "github.relatedRepos.list",
    "github.replyReviewComment",
    "github.repoConfig.get",
    "github.repos.create",
    "github.repos.get",
    "github.repos.list",
    "github.repos.owners",
    "github.repos.search",
    "github.resolveThread",
    "github.unresolveThread",
    "github.users.search",
    "hook.cancel",
    "hook.runNow",
    "host.executionContext",
    "host.providerAuthStatus",
    "host.providerDiscovery",
    "input.autocomplete",
    "linear.createIssue",
    "linear.getIssue",
    "linear.listIssues",
    "linear.listLabels",
    "linear.listProjects",
    "linear.listTeams",
    "linear.listWorkflowStates",
    "linear.searchIssues",
    "linear.updateIssue",
    "linear.viewer",
    "mcp.servers.toggle",
    "prMonitor.cancel",
    "prMonitor.flush",
    "principal.list",
    "remoteMachines.order",
    "repo.list",
    "repo.warmCache",
    "repoConfig.ensureDir",
    "repoConfig.get",
    "repoConfig.has",
    "repoConfig.save",
    "rules.list",
    "script.archive",
    "script.create",
    "script.remove",
    "script.restore",
    "scriptMonitor.cancel",
    "scriptMonitor.cancelRun",
    "sentry.assignIssue",
    "sentry.getIssue",
    "sentry.ignoreIssue",
    "sentry.listIssues",
    "sentry.listProjects",
    "sentry.resolveIssue",
    "sentry.searchIssues",
    "terminal.create",
    "terminal.getBuffer",
    "terminal.kill",
    "terminal.list",
    "terminal.readOutput",
    "terminal.resize",
    "terminal.targets",
    "terminal.write",
    "voice.getWorkspaceVocabulary",
    "voice.transcribe",
    "voice.whisperModels.delete",
    "voice.whisperModels.download",
    "voice.whisperModels.list",
    "workspace.archive",
    "workspace.cancelDelete",
    "workspace.cleanup",
    "workspace.create",
    "workspace.delete",
    "workspace.detectProjectType",
    "workspace.diskUsage",
    "workspace.export.abort",
    "workspace.export.finalize",
    "workspace.export.read",
    "workspace.export.start",
    "workspace.findRepositories",
    "workspace.generateSetupScript",
    "workspace.getPrimaryClient",
    "workspace.getSetupScript",
    "workspace.import.abort",
    "workspace.import.begin",
    "workspace.import.chunk",
    "workspace.import.commit",
    "workspace.initializeRepository",
    "workspace.invite.create",
    "workspace.invite.list",
    "workspace.invite.revoke",
    "workspace.members.add",
    "workspace.members.remove",
    "workspace.restore",
    "workspace.retire",
    "workspace.saveSetupScript",
    "workspace.setAutoCommit",
    "workspace.setHome",
    "workspace.setPrimaryClient",
    "workspace.transfer.plan",
    "workspace.unarchive",
];

pub(crate) fn member_may_call(method: &str) -> bool {
    collaborator_may_call(method) || MEMBER_METHODS.contains(&canonical_method(method))
}

/// Methods the Assistant's generic `ws.rpc` path refuses even with the
/// user's approval (`-32003`, `data.code: "forbidden-to-agent"`). Each entry
/// is `(canonical method, reason)`. The golden
/// `tests/goldens/agent_rpc_classes.txt` freezes every method's agent class,
/// so a new method is classified explicitly.
///
/// Rules: credential and access administration; anything that answers a
/// prompt, approval, permission or secret request (the Assistant must never
/// approve its own actions); anything that changes agent features, approval
/// or safety settings; owner-only transport surfaces that have their own
/// agent tools.
pub const AGENT_FORBIDDEN_METHODS: &[(&str, &str)] = &[
    (
        "agent.compact",
        "Compaction is the user's resume-cost choice; agents cannot compact an agent.",
    ),
    (
        "agent.dismissQuestions",
        "Answers the user's pending question cards.",
    ),
    (
        "agent.handOff",
        "Handing off is the user's resume-cost choice; an agent cannot hand off itself or another agent.",
    ),
    ("agent.resolveProposal", "Answers an approval card."),
    (
        "agent.resolveRpcProposal",
        "Approves the Assistant's own held calls.",
    ),
    ("agent.respondPermission", "Answers a permission prompt."),
    (
        "agent.setGoal",
        "The conversation goal is the user's; one agent cannot set another agent's goal.",
    ),
    (
        "backends.report",
        "Only owner apps report their own backends.",
    ),
    (
        "browser.closeTab",
        "Owner browser surface; agents use ws.browser.",
    ),
    (
        "browser.exec",
        "Owner browser surface; agents use ws.browser.",
    ),
    (
        "browser.listTabs",
        "Owner browser surface; agents use ws.browser.",
    ),
    (
        "browser.navigateTab",
        "Owner browser surface; agents use ws.browser.",
    ),
    (
        "browser.removeTab",
        "Owner browser surface; agents use ws.browser.",
    ),
    (
        "browser.syncTabs",
        "Owner browser surface; agents use ws.browser.",
    ),
    (
        "browser.upsertTab",
        "Owner browser surface; agents use ws.browser.",
    ),
    ("cloudMachines.configure", "Stores a provider API key."),
    (
        "desktop.getState",
        "Owner desktop-control surface; agents use ws.desktop.",
    ),
    (
        "desktop.pushFrame",
        "Owner desktop-control surface; agents use ws.desktop.",
    ),
    (
        "desktop.respondPermission",
        "Answers a desktop-control consent prompt.",
    ),
    (
        "desktop.revoke",
        "Owner desktop-control surface; agents use ws.desktop.",
    ),
    ("desktop.setPermission", "Grants desktop-control consent."),
    (
        "executor.invite.create",
        "Mints a node invite (access administration).",
    ),
    ("executor.mint", "Mints an executor credential."),
    ("executor.revoke", "Revokes an executor credential."),
    ("github.cancelAuth", "Drives a forge sign-in flow."),
    ("github.connect", "Connects a forge credential."),
    (
        "github.identityProof.create",
        "Creates a forge identity proof.",
    ),
    (
        "github.identityProof.delete",
        "Deletes a forge identity proof.",
    ),
    (
        "github.repos.create",
        "Creating a repository is a host owner's action (repo-create-owner-only).",
    ),
    (
        "github.repos.owners",
        "Repository creation is a host owner's action (repo-create-owner-only).",
    ),
    ("github.revoke", "Revokes a forge credential."),
    ("host.exec", "Owner shell surface; agents use ws.host."),
    (
        "host.execStream",
        "Owner shell surface; agents use ws.host.",
    ),
    (
        "host.execStream.cancel",
        "Owner shell surface; agents use ws.host.",
    ),
    (
        "host.execStream.write",
        "Owner shell surface; agents use ws.host.",
    ),
    (
        "host.invite.create",
        "Mints a host invite (access administration).",
    ),
    (
        "host.invite.list",
        "Returns live invite links (access credentials).",
    ),
    (
        "host.invite.revoke",
        "Revokes a host invite (access administration).",
    ),
    (
        "host.members.remove",
        "Removes a host member (access administration).",
    ),
    ("identity.cancelAuth", "Drives a sign-in flow."),
    ("identity.connect", "Connects an account credential."),
    ("identity.revoke", "Revokes an account credential."),
    ("identity.select", "Switches the account credential."),
    ("mcp.oauth.delete", "Deletes stored MCP OAuth credentials."),
    ("mcp.oauth.get", "Reads stored MCP OAuth credentials."),
    ("mcp.oauth.list", "Lists stored MCP OAuth credentials."),
    ("mcp.oauth.set", "Writes stored MCP OAuth credentials."),
    (
        "media.mintTicket",
        "Mints an HTTP media streaming ticket (credential material).",
    ),
    ("pairing.getInfo", "Returns pairing credentials."),
    ("pairing.getSelfInfo", "Returns pairing credentials."),
    ("principal.revokeSelf", "Revokes a principal credential."),
    (
        "providers.authFlow.cancel",
        "Drives a provider sign-in flow.",
    ),
    (
        "providers.authFlow.deliverCallback",
        "Delivers a provider OAuth callback.",
    ),
    (
        "providers.authFlow.start",
        "Drives a provider sign-in flow.",
    ),
    (
        "providers.authFlow.status",
        "Reads provider sign-in flow state.",
    ),
    (
        "providers.authFlow.submitCode",
        "Submits a provider sign-in verification code.",
    ),
    ("providers.profiles.create", "Stores provider credentials."),
    ("providers.profiles.update", "Stores provider credentials."),
    ("push.createLink", "Mints a push credential."),
    ("push.revokeLink", "Revokes a push credential."),
    ("remoteMachines.add", "Stores a remote machine credential."),
    ("remoteMachines.claim", "Redeems a remote machine invite."),
    (
        "remoteMachines.transferExport",
        "Mints runner transfer invites and exports cloud keys.",
    ),
    (
        "remoteMachines.transferImport",
        "Imports runner invites, cloud keys, and saved host credentials.",
    ),
    (
        "savedHosts.exportSecrets",
        "Returns saved host bearer tokens.",
    ),
    ("savedHosts.remove", "Deletes a saved host credential."),
    ("savedHosts.upsert", "Stores saved host bearer tokens."),
    ("secret.dismiss", "Answers a secret request."),
    ("secret.forget", "Deletes a stored secret."),
    (
        "secret.provide",
        "Answers a secret request with a secret value.",
    ),
    ("server.pairingInfo", "Returns pairing credentials."),
    ("server.rotateToken", "Rotates the access token."),
    (
        "settings.reset",
        "Changes agent features, approval or safety settings.",
    ),
    (
        "settings.update",
        "Changes agent features, approval or safety settings.",
    ),
    ("sourceControl.cancelAuth", "Drives a forge sign-in flow."),
    (
        "sourceControl.connect",
        "Connects a forge credential (a PAT would ride the card).",
    ),
    (
        "sourceControl.gitlab.childGit.set",
        "Changes which credential child git uses.",
    ),
    (
        "sourceControl.identityProof.create",
        "Creates a forge identity proof.",
    ),
    (
        "sourceControl.identityProof.delete",
        "Deletes a forge identity proof.",
    ),
    ("sourceControl.revoke", "Revokes a forge credential."),
    ("system.gitCredential", "Returns a git credential."),
    (
        "terminal.write",
        "Raw terminal input; agents use ws.terminal.",
    ),
    (
        "workspace.invite.create",
        "Mints a workspace invite (access administration).",
    ),
    (
        "workspace.invite.list",
        "Returns live invite links (access credentials).",
    ),
    (
        "workspace.invite.revoke",
        "Revokes a workspace invite (access administration).",
    ),
    (
        "workspace.members.add",
        "Adds a workspace member (access administration).",
    ),
    (
        "workspace.members.remove",
        "Removes a workspace member (access administration).",
    ),
    (
        "workspace.members.setRole",
        "Changes a member role (access administration).",
    ),
];

/// Connection-stateful methods the agent path cannot serve (`-32601`,
/// `data.code: "unsupported-on-agent-path"`), on top of every
/// [`PayloadClass::Subscription`] method and every `*.subscribe` /
/// `*.unsubscribe` channel. Each entry is `(canonical method, reason)`.
pub const AGENT_UNSUPPORTED_METHODS: &[(&str, &str)] = &[
    (
        "app.session.attach",
        "Binds an app connection (first request only).",
    ),
    ("client.hello", "Binds a client connection."),
    ("drafts.clear", "Needs a client.hello binding."),
    ("drafts.get", "Needs a client.hello binding."),
    ("drafts.set", "Needs a client.hello binding."),
    ("invite.accept", "Unauthenticated invite endpoint only."),
    ("invite.challenge", "Unauthenticated invite endpoint only."),
    ("invite.inspect", "Unauthenticated invite endpoint only."),
    ("invite.prove", "Unauthenticated invite endpoint only."),
    ("note.presence.update", "Connection presence lease."),
    ("presence.update", "Connection presence lease."),
];

/// The reported `daemonMode` (`client.hello` `server.daemonMode`, the
/// `host.status` and `pairing.getInfo` results): the running process's mode,
/// so `serve --node` reports `node` whatever `daemon.mode` says.
#[must_use]
pub fn daemon_mode(mode: intent_core::settings_file::DaemonMode) -> &'static str {
    use intent_core::settings_file::DaemonMode;
    match mode {
        DaemonMode::Regular => "regular",
        DaemonMode::Node => "node",
        DaemonMode::Orchestrator => "orchestrator",
    }
}

/// Human message of a node-mode refusal (`-32003`, `data.code: "node-mode"`).
pub const NODE_MODE_ERROR_MESSAGE: &str = "Not available in node mode";

/// `error.data` of a node-mode refusal: `{ code: "node-mode", detail }`.
#[must_use]
pub fn node_mode_error_data(detail: &str) -> serde_json::Value {
    serde_json::json!({ "code": "node-mode", "detail": detail })
}

/// The deny-by-default method list a daemon in **node mode** serves
/// (`intentd serve --node` or `daemon.mode = "node"`; monorepo nodes.md
/// "Node mode"). Node mode turns the daemon's own orchestration off, so every
/// other method — on every transport, local UDS included — is refused with
/// `-32003` `data.code: "node-mode"` before any fast path or the router runs.
/// The per-caller gates still apply on top (a guest calling a listed method is
/// still refused by [`COLLABORATOR_METHODS`]), and local-only methods stay
/// local-only. Adding a method is a deliberate one-line opt-in here plus the
/// refused golden (`tests/goldens/node_mode_refused.txt`). The executor link's
/// frame list is a second, separate opt-in.
pub const NODE_MODE_METHODS: &[(&str, &str)] = &[
    (
        "agent.memoryUsage",
        "Owner: the hosted agents' memory (`intentd agents`, the Agent memory dialog).",
    ),
    (
        "client.hello",
        "Session handshake; every client sends it first.",
    ),
    (
        "executor.invite.create",
        "Owner: mint a single-use node invite (`intentd pair --node`).",
    ),
    (
        "executor.list",
        "Owner: the backends with access to this machine.",
    ),
    (
        "executor.mint",
        "Owner: expose this machine to a backend (one scoped credential).",
    ),
    ("executor.revoke", "Owner: withdraw a backend's access."),
    (
        "host.status",
        "Host OS, display and locality probe used by clients and the sitter.",
    ),
    (
        "models.list",
        "The models this machine's providers offer (capabilities report).",
    ),
    (
        "pairing.getInfo",
        "Pairing payload for the owner's own devices; local-only as today.",
    ),
    (
        "pairing.getSelfInfo",
        "This machine's own pairing identity; local-only as today.",
    ),
    (
        "principal.me",
        "The caller's own role, so a client offers owner-only actions.",
    ),
    (
        "providers.catalog",
        "The provider catalog, for the capabilities report.",
    ),
    (
        "providers.profiles.list",
        "Provider profile metadata reads (no secret values).",
    ),
    (
        "server.pairingInfo",
        "Listener routes and certificate pin; local-only as today.",
    ),
    (
        "settings.get",
        "Only the remoteAgents.*, daemon.* and server.* keys (services refuse the rest).",
    ),
    (
        "settings.update",
        "Only the remoteAgents.*, daemon.* and server.* keys (services refuse the rest).",
    ),
    ("system.requestUpdate", "Sitter update handshake."),
    ("system.shutdown", "Sitter restart / intentd stop."),
    (
        "system.startupStatus",
        "Startup progress, polled by the sitter and clients.",
    ),
    (
        "system.status",
        "Liveness and status snapshot (intentd status, the sitter).",
    ),
];

/// Whether a daemon in node mode serves `method` (aliases canonicalised).
#[must_use]
pub fn node_mode_may_call(method: &str) -> bool {
    static ALLOWED: OnceLock<HashSet<&'static str>> = OnceLock::new();
    ALLOWED
        .get_or_init(|| NODE_MODE_METHODS.iter().map(|(m, _)| *m).collect())
        .contains(canonical_method(method))
}

/// The HTTP paths of the WSS listener a daemon in node mode serves: health,
/// the JSON-RPC socket (gated by [`NODE_MODE_METHODS`]), the executor link
/// and the node invite claim. The guest invite endpoint and the loopback preview tunnel belong to
/// the orchestration that node mode turns off and are refused with `403`.
pub const NODE_MODE_HTTP_PATHS: &[&str] = &[
    "/health",
    intent_core::node_invite::CLAIM_PATH,
    crate::node_link::GIT_PATH,
    crate::node_link::LINK_PATH,
    crate::node_link::MEDIA_PATH,
    "/ws",
];

/// Whether a daemon in node mode serves the HTTP `path`.
#[must_use]
pub fn node_mode_serves_path(path: &str) -> bool {
    NODE_MODE_HTTP_PATHS.contains(&path)
}

/// Human message of a cloud-tenant refusal (`-32003`, `data.code:
/// "cloud-managed"`).
pub const CLOUD_MANAGED_ERROR_MESSAGE: &str = "Managed by Intent cloud";

/// `error.data` of a cloud-tenant refusal: `{ code: "cloud-managed", detail }`.
#[must_use]
pub fn cloud_managed_error_data(detail: &str) -> serde_json::Value {
    serde_json::json!({ "code": intent_core::CLOUD_MANAGED_CODE, "detail": detail })
}

/// `error.data` of an orchestrator-mode refusal: `{ code: "orchestrator-mode", detail }`.
#[must_use]
pub fn orchestrator_mode_error_data(detail: &str) -> serde_json::Value {
    serde_json::json!({ "code": "orchestrator-mode", "detail": detail })
}

/// Why a cloud tenant ([`intent_core::TenantKind::Cloud`]) refuses a method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloudRefusal {
    /// Membership and invites: the account API owns who is in a tenant.
    Membership,
    /// Pairing and server tokens: a cloud tenant has no owner token and no
    /// per-principal bearer credentials.
    Credential,
    /// Runs a process, or reads or writes host paths, on the server host;
    /// a cloud tenant's work runs on a machine.
    HeadExecution,
    /// Writes state the server process keeps for all of its tenants
    /// together (the plugin folder, `~/.intent/plugins`), so one tenant's
    /// change would reach the others.
    SharedServerState,
}

impl CloudRefusal {
    /// The class's golden spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Membership => "membership",
            Self::Credential => "credential",
            Self::HeadExecution => "head-execution",
            Self::SharedServerState => "shared-server-state",
        }
    }
}

/// The methods a cloud tenant refuses on every transport and to every
/// caller (`-32003`, `data.code: "cloud-managed"`), before any fast path or
/// the router runs (monorepo cloud accounts design §6.8). Sorted; aliases
/// are canonicalised at lookup. Work that may run on a machine home
/// (`terminal.create`, `script.start`, `host.exec` …) is not listed here:
/// it is refused in the services only where it would fall back to this
/// host (`Services::require_head_execution`). The golden
/// `tests/goldens/cloud_tenant_methods.txt` classifies every client-callable
/// method, so a new one is reviewed for cloud tenants.
pub const CLOUD_TENANT_REFUSED_METHODS: &[(&str, CloudRefusal)] = &[
    ("app.exec.run", CloudRefusal::HeadExecution),
    ("app.fs.delete", CloudRefusal::HeadExecution),
    ("app.fs.list", CloudRefusal::HeadExecution),
    ("app.fs.mkdir", CloudRefusal::HeadExecution),
    ("app.fs.read", CloudRefusal::HeadExecution),
    ("app.fs.stat", CloudRefusal::HeadExecution),
    ("app.fs.write", CloudRefusal::HeadExecution),
    ("app.session.grantPath", CloudRefusal::HeadExecution),
    ("executor.invite.create", CloudRefusal::Credential),
    ("executor.mint", CloudRefusal::Credential),
    ("git.clone", CloudRefusal::HeadExecution),
    ("host.checkAuggie", CloudRefusal::HeadExecution),
    ("host.checkGh", CloudRefusal::HeadExecution),
    ("host.checkGit", CloudRefusal::HeadExecution),
    ("host.checkNode", CloudRefusal::HeadExecution),
    ("host.createDirectory", CloudRefusal::HeadExecution),
    ("host.directoryStatus", CloudRefusal::HeadExecution),
    ("host.env", CloudRefusal::HeadExecution),
    ("host.findApp", CloudRefusal::HeadExecution),
    ("host.findBinary", CloudRefusal::HeadExecution),
    ("host.invite.create", CloudRefusal::Membership),
    ("host.invite.list", CloudRefusal::Membership),
    ("host.invite.revoke", CloudRefusal::Membership),
    ("host.invite.searchAccounts", CloudRefusal::Membership),
    ("host.listDirectory", CloudRefusal::HeadExecution),
    ("host.listInstalledEditors", CloudRefusal::HeadExecution),
    ("host.members.remove", CloudRefusal::Membership),
    ("host.openInEditor", CloudRefusal::HeadExecution),
    ("host.prepareProviderAdapters", CloudRefusal::HeadExecution),
    ("host.toolAvailability", CloudRefusal::HeadExecution),
    ("invite.accept", CloudRefusal::Membership),
    ("invite.challenge", CloudRefusal::Membership),
    ("invite.inspect", CloudRefusal::Membership),
    ("invite.prove", CloudRefusal::Membership),
    ("pairing.getInfo", CloudRefusal::Credential),
    ("pairing.getSelfInfo", CloudRefusal::Credential),
    ("plugin.install", CloudRefusal::SharedServerState),
    ("plugin.toggle", CloudRefusal::SharedServerState),
    ("plugin.uninstall", CloudRefusal::SharedServerState),
    ("plugin.update", CloudRefusal::SharedServerState),
    ("principal.revokeSelf", CloudRefusal::Membership),
    ("repo.list", CloudRefusal::HeadExecution),
    ("repo.remove", CloudRefusal::HeadExecution),
    ("repo.warmCache", CloudRefusal::HeadExecution),
    ("server.pairingInfo", CloudRefusal::Credential),
    ("server.rotateToken", CloudRefusal::Credential),
    ("workspace.findRepositories", CloudRefusal::HeadExecution),
    (
        "workspace.initializeRepository",
        CloudRefusal::HeadExecution,
    ),
    ("workspace.invite.create", CloudRefusal::Membership),
    ("workspace.invite.list", CloudRefusal::Membership),
    ("workspace.invite.revoke", CloudRefusal::Membership),
];

/// Why a cloud tenant refuses `method`, or `None` when it serves it
/// (aliases canonicalised).
#[must_use]
pub fn cloud_tenant_refusal(method: &str) -> Option<CloudRefusal> {
    static REFUSED: OnceLock<HashMap<&'static str, CloudRefusal>> = OnceLock::new();
    REFUSED
        .get_or_init(|| CLOUD_TENANT_REFUSED_METHODS.iter().copied().collect())
        .get(canonical_method(method))
        .copied()
}

/// The HTTP paths a cloud tenant does not serve, and the status each gets:
/// the unauthenticated guest invite endpoint (`404`: invites live in the
/// account API) and the loopback preview tunnel (`403`: it reaches the
/// shared server's loopback).
pub const CLOUD_TENANT_REFUSED_PATHS: &[(&str, u16)] =
    &[(crate::ws::INVITE_PATH, 404), ("/tunnel", 403)];

/// The status a cloud tenant answers `path` with when it does not serve it.
#[must_use]
pub fn cloud_tenant_refused_path(path: &str) -> Option<u16> {
    CLOUD_TENANT_REFUSED_PATHS
        .iter()
        .find(|(refused, _)| *refused == path)
        .map(|(_, status)| *status)
}

/// Response-size budget for a [`PayloadClass::BoundedRead`] method: the
/// serialized result must stay under this many bytes on the large
/// daemon-state fixture the payload sweep in `intent-app` builds.
pub const READ_PAYLOAD_BUDGET_BYTES: usize = 500 * 1024;

/// Byte cap of one transfer chunk before base64 (`file.readChunk`,
/// `workspace.export.read`); the same constant the service layer enforces.
const IMPORT_MAX_CHUNK_BYTES: usize =
    intent_services::feature_api::feature_ports::IMPORT_MAX_CHUNK_BYTES;

/// How large one response of a method may legitimately be. See
/// [`PAYLOAD_CLASSES`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadClass {
    /// A read of daemon state that must stay under
    /// [`READ_PAYLOAD_BUDGET_BYTES`] on the large fixture.
    BoundedRead,
    /// An intentional large payload (file, blob, asset, export chunk).
    /// `cap_param` is the request param a caller sets to shrink one
    /// response, and `max_bytes` the most one response may carry before
    /// encoding whatever the caller sends. `cap_param` is `None` when no
    /// request param bounds the bytes: either the object is sent whole
    /// (`max_bytes` is then the outbound frame cap) or the server cuts
    /// fixed-size chunks (`max_bytes` is that chunk cap).
    BulkTransfer {
        /// Request param that shrinks one response, or `None` when the
        /// bound is server-side only.
        cap_param: Option<&'static str>,
        /// Most bytes one response carries before encoding.
        max_bytes: usize,
    },
    /// A read proxied to GitHub, Linear, Sentry or GitLab. `page_param`
    /// names the page-size param the daemon clamps; `None` for a
    /// single-object read with no page.
    ExternalProxy {
        /// Clamped page-size param, or `None` for a single object.
        page_param: Option<&'static str>,
    },
    /// A subscription handshake or event-stream control. The reply is an
    /// acknowledgement; any initial state goes out as a seq-0 snapshot
    /// listed in [`SNAPSHOT_CHANNELS`].
    Subscription,
    /// A write or side effect (including model calls that spend tokens).
    /// Out of the payload sweep for now.
    Mutation,
}

/// One row of [`PAYLOAD_CLASSES`]: a method, its payload class, and a short
/// reason saying what it returns or does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayloadBudget {
    /// Canonical method name from [`ROUTER_METHODS`] or the fast paths.
    pub method: &'static str,
    /// The payload class the method belongs to.
    pub class: PayloadClass,
    /// What the method returns or does, in one short sentence.
    pub reason: &'static str,
}

const fn bounded(method: &'static str, reason: &'static str) -> PayloadBudget {
    PayloadBudget {
        method,
        class: PayloadClass::BoundedRead,
        reason,
    }
}

const fn bulk(
    method: &'static str,
    cap_param: Option<&'static str>,
    max_bytes: usize,
    reason: &'static str,
) -> PayloadBudget {
    PayloadBudget {
        method,
        class: PayloadClass::BulkTransfer {
            cap_param,
            max_bytes,
        },
        reason,
    }
}

const fn proxy(
    method: &'static str,
    page_param: Option<&'static str>,
    reason: &'static str,
) -> PayloadBudget {
    PayloadBudget {
        method,
        class: PayloadClass::ExternalProxy { page_param },
        reason,
    }
}

const fn subscription(method: &'static str, reason: &'static str) -> PayloadBudget {
    PayloadBudget {
        method,
        class: PayloadClass::Subscription,
        reason,
    }
}

const fn mutation(method: &'static str, reason: &'static str) -> PayloadBudget {
    PayloadBudget {
        method,
        class: PayloadClass::Mutation,
        reason,
    }
}

/// Mutations an open window sends by itself (read markers, layout, caches,
/// snapshots, traffic meters), so they do not show that anyone is there.
const AUTOMATIC_MUTATIONS: &[&str] = &[
    "accept-changes.prepare",
    "accept-changes.reconcile",
    "accept-changes.release",
    "agent.importableSessions.list",
    "agent.markSeen",
    "app.network.fetch",
    "app.session.attach",
    "app.session.close",
    "app.session.open",
    "client.hello",
    "desktop.pushFrame",
    "git.fetch",
    "host.prepareProviderAdapters",
    "pr.refresh",
    "remoteLinkTraffic.start",
    "remoteLinkTraffic.stop",
    "remoteMachines.refresh",
    "repo.warmCache",
    "sourceControl.checkout.capture",
    "sourceControl.checkout.release",
    "sourceControl.checkout.warm",
    "sourceControl.read.capture",
    "sourceControl.read.captureScoped",
    "sourceControl.read.release",
    "sourceControl.read.releaseScoped",
    "storage.scan",
    "terminal.resize",
    "workspace.markSeen",
    "workspace.repositoryContext.capture",
    "workspace.repositoryContext.release",
    "workspace.setPrimaryClient",
    "workspace.updateUiContext",
];

/// Whether a client call of `method` shows that someone is using this daemon
/// (`intent_core::sandbox_idle`): a change, not a read or a window's own
/// upkeep.
pub(crate) fn is_client_use(method: &str) -> bool {
    let method = canonical_method(method);
    PAYLOAD_CLASSES
        .iter()
        .any(|row| row.method == method && row.class == PayloadClass::Mutation)
        && !AUTOMATIC_MUTATIONS.contains(&method)
}

/// Every router and fast-path method, in exactly one payload class, sorted
/// by method. The golden tests in `catalog/tests.rs` fail when a method in
/// [`ROUTER_METHODS`] or the fast paths is missing here, listed twice, or
/// listed but no longer cataloged. Public so the payload sweep in
/// `intent-app` can call every [`PayloadClass::BoundedRead`] method against
/// the large fixture.
pub const PAYLOAD_CLASSES: &[PayloadBudget] = &[
    mutation("accept-changes.addRemote", "Adds a git remote."),
    mutation("accept-changes.execute", "Commits, pushes and opens the PR as the primary user."),
    bounded("accept-changes.getStatus", "Accept-changes progress for one workspace."),
    mutation("accept-changes.mergePR", "Merges a PR on the forge."),
    mutation("accept-changes.prepare", "Stages the accept-changes plan."),
    mutation("accept-changes.reconcile", "Reconciles accept-changes state with the forge."),
    mutation("accept-changes.release", "Releases the accept-changes lease."),
    mutation("agent.appendMessage", "Appends a conversation row."),
    mutation("agent.cancelDelete", "Cancels a pending agent deletion."),
    mutation("agent.cancelSubscriptions", "Cancels an agent's event subscriptions."),
    mutation("agent.compact", "Compacts an agent's context, then sends a message."),
    mutation("agent.completeOnce", "One-shot model completion; spends tokens."),
    mutation("agent.create", "Creates an agent."),
    mutation("agent.delegate", "Creates and starts a delegated agent."),
    mutation("agent.delete", "Deletes an agent."),
    bounded("agent.diagnostics", "Agent status, queue and subscription digest."),
    mutation("agent.dismissQuestions", "Dismisses pending structured questions."),
    mutation("agent.editAndRegenerate", "Edits a user message and regenerates."),
    mutation("agent.editQueuedMessage", "Edits a queued message."),
    mutation("agent.enhancePrompt", "Rewrites a prompt with a model; spends tokens."),
    bounded("agent.get", "One agent record."),
    bounded("agent.getCondensedGroup", "One paginated condensed group header or message range page."),
    bounded("agent.getCondensedTimeline", "One paginated condensed timeline page."),
    bounded("agent.getConversation", "One paginated transcript page."),
    bounded("agent.getCreationPreferences", "Workspace specialist preference."),
    bounded("agent.getMessageBlock", "One content block, capped at 480,000 bytes per page and paged by offset / nextOffset."),
    bounded("agent.getModels", "Model options for one agent."),
    bounded("agent.getQueue", "One agent's pending queue."),
    bounded("agent.getSession", "One ACP session summary."),
    bounded("agent.getSessionStats", "Token and turn counters."),
    bounded("agent.getSubscriptions", "One agent's event subscriptions."),
    mutation("agent.handOff", "Creates a successor agent and retires the source."),
    mutation("agent.importSession", "Imports a provider session as a new agent with its history."),
    mutation("agent.importableSessions.list", "Starts each provider's adapter to list its sessions (side effect); page capped at 200."),
    bounded("agent.list", "Agents of one workspace."),
    bounded("agent.listActive", "Active agents across workspaces."),
    bounded("agent.listInterrupted", "Agents interrupted by a restart."),
    bounded("agent.listUserMessages", "User rows of one conversation (prompt history)."),
    mutation("agent.markSeen", "Clears the unseen marker."),
    bounded("agent.memoryUsage", "Per-agent memory counters."),
    bounded("agent.pendingPermissions", "Outstanding permission prompts."),
    mutation("agent.queueMessage", "Queues a message."),
    mutation("agent.removeQueuedMessage", "Retracts a queued message."),
    mutation("agent.rename", "Renames an agent."),
    mutation("agent.replaceMessages", "Replaces conversation rows."),
    mutation("agent.reportToParent", "Posts a report to the parent agent."),
    mutation("agent.resolveInterrupted", "Resumes or dismisses an interrupted agent."),
    mutation("agent.resolveProposal", "Applies or rejects an agent proposal."),
    mutation("agent.resolveRpcProposal", "Approves (runs) or rejects the Assistant's held daemon calls."),
    mutation("agent.respondPermission", "Answers a permission prompt."),
    mutation("agent.restore", "Restores a retired agent."),
    mutation("agent.retire", "Retires an agent."),
    mutation("agent.retry", "Retries a failed turn."),
    mutation("agent.retrySetup", "Runs a remote agent's failed setup again."),
    bounded("agent.rpcMethods", "This daemon's agent classes for the Assistant's ws.rpc."),
    mutation("agent.sendMessage", "Sends a message and starts a turn."),
    mutation("agent.sendQueuedMessageNow", "Promotes a queued message."),
    mutation("agent.sendQueuedMessagesNow", "Sends the queue as one batch."),
    mutation("agent.sendToTask", "Messages a task's agent."),
    mutation("agent.setGoal", "Sets or removes the conversation goal."),
    mutation("agent.setModel", "Switches the agent model."),
    mutation("agent.stop", "Stops the running turn."),
    subscription("agent.subscribe", "Registers an agent event or collection subscription; the seq-0 snapshot is listed in SNAPSHOT_CHANNELS."),
    bounded("agent.summary", "Short summary of one agent's work."),
    subscription("agent.unsubscribe", "Drops an agent subscription."),
    mutation("agent.update", "Updates agent metadata."),
    mutation("agent.wakeOrCreate", "Resumes or creates a task agent."),
    bounded("agent.workers.list", "Background workers of one agent."),
    mutation("agent.workers.stop", "Stops a background worker."),
    subscription("agent.workers.subscribe", "Registers a worker subscription; the seq-0 snapshot is listed in SNAPSHOT_CHANNELS."),
    mutation("app.approve", "Approves an app for its installed bundle hash."),
    bounded("app.audit.list", "One page of an app's audit rows (at most 500, each with a summary of at most 1024 chars)."),
    mutation("app.complete", "App one-shot model completion; spends tokens."),
    mutation("app.exec.run", "Runs one command for an app (M3); stdout and stderr are capped at 1 MiB each."),
    mutation("app.fs.delete", "Deletes a path inside an app's granted roots."),
    bounded("app.fs.list", "One page of a directory listing (at most 1000 entries)."),
    mutation("app.fs.mkdir", "Creates a directory inside an app's granted roots."),
    bulk("app.fs.read", Some("length"), 16 * 1024 * 1024, "One file range for an app, at most 16 MiB before base64."),
    bounded("app.fs.stat", "One path's metadata."),
    mutation("app.fs.write", "Writes a file inside an app's granted roots (at most 16 MiB)."),
    bounded("app.get", "One installed app record."),
    mutation("app.install", "Installs or replaces an app bundle in the library."),
    bounded("app.list", "The installed app records."),
    bounded("app.models.list", "The one-shot providers and their cached models, for an app."),
    mutation("app.network.fetch", "One HTTP request for an app (M3) in its granted origins; the body is capped at 16 MiB."),
    mutation("app.notify", "Validates and rate-limits an app notification."),
    bounded("app.pendingPermissions", "The open app permission prompts (at most 2 per app)."),
    bulk("app.readBundle", None, 16 * 1024 * 1024, "One installed bundle file, whole (at most 16 MiB before base64)."),
    mutation("app.respondPermission", "Answers an app permission prompt."),
    mutation("app.revoke", "Revokes an app approval and ends its session."),
    mutation("app.secrets.dismiss", "Ends a pending app secret request without a value."),
    mutation("app.secrets.forget", "Drops provided app secret values."),
    bounded("app.secrets.list", "The granted secret names of an app (at most 16), never a value."),
    mutation("app.secrets.provide", "Stores an app secret value in memory."),
    mutation("app.secrets.request", "Asks the user for an app secret value."),
    mutation("app.session.attach", "Narrows a fresh connection to an app principal."),
    mutation("app.session.close", "Ends an app session."),
    mutation("app.session.grantPath", "Adds a session-only path grant for an app."),
    mutation("app.session.open", "Opens an app session and mints its token."),
    mutation("app.storage.delete", "Deletes one app storage key."),
    bounded("app.storage.get", "One app storage value (at most 256 KiB)."),
    bounded("app.storage.list", "One page of app storage keys (at most 1000 of 256 bytes)."),
    mutation("app.storage.set", "Writes one app storage key."),
    mutation("app.uninstall", "Removes an app, its files and its storage."),
    bounded("app.workspaces.get", "Read-only metadata of one workspace, for an app."),
    bounded("app.workspaces.list", "One page of read-only workspace metadata, for an app (at most 200)."),
    mutation("backends.report", "An owner app reports the backends it holds credentials for (no tokens)."),
    mutation("browser.closeTab", "Closes a tab."),
    mutation("browser.exec", "Reverse RPC that drives the client browser."),
    bounded("browser.listTabs", "Browser tab registry."),
    mutation("browser.navigateTab", "Navigates a tab."),
    mutation("browser.removeTab", "Removes a tab record."),
    mutation("browser.syncTabs", "Replaces the tab registry."),
    mutation("browser.upsertTab", "Writes a tab record."),
    mutation("client.hello", "Binds the connection to a client id."),
    bounded("client.list", "Connected clients."),
    mutation("cloudMachines.configure", "Saves the E2B provider after testing its key."),
    mutation("cloudMachines.kill", "Final-stops a cloud machine's agents and deletes its sandbox."),
    bounded("cloudMachines.list", "The cloud machine providers and live cloud machines."),
    mutation("cloudMachines.pause", "Pauses a cloud machine's sandbox."),
    mutation("cloudMachines.remove", "Removes the E2B provider and its sandboxes."),
    mutation("comment.add", "Adds a comment."),
    mutation("comment.delete", "Deletes a comment."),
    bounded("comment.getThread", "One comment thread."),
    bounded("comment.list", "Comment threads of one note."),
    mutation("comment.resolveThread", "Resolves a thread."),
    mutation("comment.respond", "Replies in a thread."),
    bounded("crossWorkspace.listNotes", "Notes of a sibling workspace."),
    bounded("crossWorkspace.listSiblings", "Sibling workspaces of one repository."),
    bounded("crossWorkspace.readNote", "One note of a sibling workspace."),
    bounded("debug.sampleStacks", "Point-in-time sample of daemon thread stacks."),
    bounded("desktop.getState", "Desktop control state."),
    mutation("desktop.pushFrame", "Pushes a live desktop frame into volatile session cache."),
    mutation("desktop.respondPermission", "Answers a desktop-control consent prompt."),
    mutation("desktop.revoke", "Revokes desktop control."),
    mutation("desktop.setPermission", "Sets desktop-control permission."),
    bounded("discussion.conversations", "Discussion conversations page."),
    mutation("discussion.delete", "Deletes a discussion."),
    bounded("discussion.list", "One discussion's message page."),
    mutation("discussion.react", "Toggles a reaction."),
    bounded("discussion.recipients", "Addressable discussion recipients."),
    mutation("discussion.rename", "Renames a discussion."),
    mutation("discussion.retryAgent", "Retries an agent reply."),
    mutation("discussion.send", "Posts a message."),
    mutation("discussion.stopAgent", "Stops an agent reply."),
    mutation("drafts.clear", "Clears a draft."),
    bounded("drafts.get", "One composer draft."),
    mutation("drafts.set", "Writes a draft."),
    bounded("event.agentActivity", "Activity events in a time window."),
    bounded("event.query", "Filtered activity events."),
    bounded("event.workspaceSummary", "Aggregated activity summary."),
    subscription("events.fence", "Event-stream barrier on the connection."),
    subscription("events.subscribe", "Registers an event-stream subscription; it sends no seq-0 snapshot."),
    subscription("events.unsubscribe", "Drops an event-stream subscription."),
    mutation("executor.invite.create", "Mints a single-use node invite for another backend."),
    bounded("executor.list", "Backends with access to this machine (active executor credentials)."),
    mutation("executor.mint", "Mints an executor credential for a backend."),
    mutation("executor.revoke", "Revokes an executor credential."),
    bounded("file-tracking.getAgentLocks", "Per-agent file locks."),
    bounded("file-tracking.getChanges", "Tracked file changes."),
    bounded("file-tracking.loadCommits", "Commit list for the tracking view."),
    mutation("file-tracking.stage", "Stages files."),
    mutation("file-tracking.unstage", "Unstages files."),
    mutation("file.attachmentUpload.abort", "Aborts an attachment upload."),
    mutation("file.attachmentUpload.begin", "Starts an attachment upload."),
    mutation("file.attachmentUpload.chunk", "Uploads one attachment chunk."),
    mutation("file.attachmentUpload.commit", "Completes an attachment upload."),
    mutation("file.delete", "Deletes a file."),
    bounded("file.exists", "Whether one path exists."),
    bounded("file.getAttachmentInfo", "Metadata for one attachment."),
    bounded("file.list", "One directory listing."),
    mutation("file.mkdir", "Creates a directory."),
    mutation("file.placeAttachment", "Copies an attachment into the worktree."),
    bounded("file.read", "One UTF-8 file; with maxBytes (the app always sends it) capped at the object read cap, and the whole file goes through file.readChunk. Older callers without maxBytes get the whole file."),
    bulk("file.readChunk", Some("length"), IMPORT_MAX_CHUNK_BYTES, "Offset-windowed binary read; length is capped at the transfer chunk size before base64."),
    mutation("file.rename", "Renames a file."),
    bounded("file.stat", "Metadata for one path."),
    bounded("file.tree", "Worktree file tree."),
    mutation("file.write", "Writes a file."),
    mutation("git.agentCommit", "Commits on behalf of an agent."),
    bounded("git.branchDiff", "Diff of a branch against its base."),
    bounded("git.branchStatus", "Ahead/behind status of a branch."),
    bounded("git.changes", "Changed files of the worktree."),
    bounded("git.checkMergeConflicts", "Merge-conflict probe."),
    mutation("git.checkoutBranch", "Checks out a branch."),
    mutation("git.clone", "Clones a repository."),
    bounded("git.commitDetails", "One commit with its files."),
    bounded("git.commits", "Commit log page."),
    mutation("git.createBranch", "Creates a branch."),
    bounded("git.diffs", "Worktree diffs."),
    mutation("git.discard", "Discards changes."),
    mutation("git.fetch", "Fetches from a remote and updates refs."),
    bounded("git.getBranches", "Local and remote branches."),
    bounded("git.getConfig", "Git config values."),
    bounded("git.getRemoteUrl", "One remote URL."),
    bounded("git.numstat", "Per-file additions and deletions."),
    mutation("git.pull", "Pulls from a remote."),
    mutation("git.push", "Pushes to a remote."),
    mutation("git.removeLockFile", "Removes a stale index lock."),
    mutation("git.renameBranch", "Renames a branch."),
    bounded("git.showFile", "One blob at a ref; with maxBytes (the app always sends it) capped at the object read cap, and the whole blob goes through git.showFileChunk. Older callers without maxBytes get the whole blob."),
    bulk("git.showFileChunk", Some("length"), IMPORT_MAX_CHUNK_BYTES, "Offset-windowed blob read at a ref; length is capped at the transfer chunk size before base64."),
    mutation("git.stage", "Stages files."),
    mutation("git.stageHunk", "Stages one hunk."),
    bounded("git.status", "Worktree status."),
    mutation("git.unstage", "Unstages files."),
    mutation("git.unstageHunk", "Unstages one hunk."),
    bounded("gitRoot.list", "Registered git roots."),
    bounded("github.authStatus", "Local GitHub credential status."),
    proxy("github.branches.list", Some("limit"), "Repository branches. One GitHub page."),
    proxy("github.branches.listCached", None, "Cached branch names for one repository. Single object, no page."),
    mutation("github.cancelAuth", "Cancels a GitHub sign-in flow."),
    mutation("github.connect", "Starts a GitHub sign-in flow."),
    proxy("github.getReviewThreads", Some("limit"), "PR review threads. One GitHub page."),
    proxy("github.getUser", None, "The signed-in GitHub user. Single object, no page."),
    mutation("github.identityProof.create", "Creates an identity-proof gist."),
    mutation("github.identityProof.delete", "Deletes an identity-proof gist."),
    proxy("github.issues.get", None, "One issue. Single object, no page."),
    proxy("github.issues.list", Some("limit"), "Repository issues. One GitHub page."),
    proxy("github.issues.search", Some("limit"), "Issue search results. One GitHub page."),
    proxy("github.listReviewComments", Some("limit"), "PR review comments. One GitHub page."),
    proxy("github.pulls.checks", None, "Check runs of one PR head. Single object, no page."),
    mutation("github.pulls.create", "Opens a PR."),
    proxy("github.pulls.files", Some("limit"), "Changed files of a PR. One GitHub page."),
    proxy("github.pulls.get", None, "One PR. Single object, no page."),
    proxy("github.pulls.list", Some("limit"), "Repository PRs. One GitHub page."),
    mutation("github.pulls.merge", "Merges a PR."),
    proxy("github.pulls.reviews", Some("limit"), "PR reviews. One GitHub page."),
    proxy("github.pulls.search", Some("limit"), "PR search results. One GitHub page."),
    mutation("github.pulls.updateBranch", "Updates a PR branch."),
    proxy("github.relatedRepos.list", None, "Fork and upstream of one repository. Single object, no page."),
    mutation("github.replyReviewComment", "Replies to a review comment."),
    proxy("github.repoConfig.get", None, "Repository config file at a ref. Single object, no page."),
    mutation("github.repos.create", "Creates a GitHub repository with an initial commit."),
    proxy("github.repos.get", None, "One repository. Single object, no page."),
    proxy("github.repos.list", Some("limit"), "Accessible repositories. One GitHub page."),
    proxy("github.repos.owners", None, "The user and its organizations, at most 10 GitHub pages."),
    proxy("github.repos.search", Some("limit"), "Repository search results. One GitHub page."),
    mutation("github.resolveThread", "Resolves a review thread."),
    mutation("github.revoke", "Revokes the GitHub token."),
    mutation("github.unresolveThread", "Unresolves a review thread."),
    proxy("github.users.search", Some("limit"), "User search results. One GitHub page."),
    mutation("hook.cancel", "Cancels a hook."),
    bounded("hook.list", "Active hooks."),
    mutation("hook.runNow", "Runs a hook now."),
    bounded("host.checkAuggie", "Auggie availability probe."),
    bounded("host.checkGh", "gh availability probe."),
    bounded("host.checkGit", "git availability probe."),
    bounded("host.checkNode", "Node availability probe."),
    mutation("host.createDirectory", "Creates a host directory."),
    bounded("host.directoryStatus", "Status of one host directory."),
    bounded("host.env", "Host environment summary."),
    mutation("host.exec", "Runs a host command."),
    mutation("host.execStream", "Starts a streamed host command."),
    mutation("host.execStream.cancel", "Cancels a streamed command."),
    mutation("host.execStream.write", "Writes streamed command input."),
    bounded("host.executionContext", "Host execution context summary."),
    bounded("host.findApp", "Host app lookup."),
    bounded("host.findBinary", "Host binary lookup."),
    mutation("host.invite.create", "Creates a host invite."),
    bounded("host.invite.list", "Pending host invites."),
    mutation("host.invite.revoke", "Revokes a host invite."),
    bounded("host.invite.searchAccounts", "Account search for invites."),
    bounded("host.listDirectory", "One host directory listing."),
    bounded("host.listInstalledEditors", "Installed editors."),
    bounded("host.members.list", "Host members."),
    mutation("host.members.remove", "Removes a host member."),
    mutation("host.openInEditor", "Opens a path in an editor."),
    mutation("host.prepareProviderAdapters", "Installs provider adapters."),
    bounded("host.providerAuthStatus", "Provider sign-in status."),
    bounded("host.providerDiscovery", "Installed provider discovery."),
    mutation("host.providerTestPrompt", "Sends a provider test prompt; spends tokens."),
    bounded("host.status", "Host status."),
    bounded("host.toolAvailability", "Host tool availability."),
    bounded("identity.authStatus", "Local identity credential status."),
    mutation("identity.cancelAuth", "Cancels an identity sign-in."),
    mutation("identity.connect", "Starts an identity sign-in."),
    bounded("identity.getUser", "The selected identity."),
    mutation("identity.revoke", "Revokes an identity."),
    mutation("identity.select", "Selects the active identity."),
    mutation("input.autocomplete", "Draft continuation from a model; spends tokens."),
    mutation("invite.accept", "Accepts an invite."),
    mutation("invite.challenge", "Issues an invite challenge."),
    bounded("invite.inspect", "One invite preview."),
    mutation("invite.prove", "Proves an invite challenge."),
    bounded("linear.authStatus", "Local Linear credential status."),
    mutation("linear.createIssue", "Creates a Linear issue."),
    proxy("linear.getIssue", None, "One Linear issue. Single object, no page."),
    proxy("linear.listIssues", Some("limit"), "Linear issues. One Linear page."),
    proxy("linear.listLabels", Some("limit"), "Linear labels. One Linear page."),
    proxy("linear.listProjects", Some("limit"), "Linear projects. One Linear page."),
    proxy("linear.listTeams", Some("limit"), "Linear teams. One Linear page."),
    proxy("linear.listWorkflowStates", Some("limit"), "Linear workflow states. One Linear page."),
    proxy("linear.searchIssues", Some("limit"), "Linear issue search results. One Linear page."),
    mutation("linear.updateIssue", "Updates a Linear issue."),
    proxy("linear.viewer", None, "The signed-in Linear user. Single object, no page."),
    bounded("mcp.elicitation.list", "Pending interactive MCP elicitations."),
    mutation("mcp.elicitation.respond", "Responds to a pending MCP elicitation."),
    mutation("mcp.events.cancel", "Cancels an MCP event subscription."),
    bounded("mcp.events.list", "Active MCP event subscriptions."),
    mutation("mcp.oauth.delete", "Deletes MCP OAuth state."),
    bounded("mcp.oauth.get", "One MCP OAuth record."),
    bounded("mcp.oauth.list", "MCP OAuth records."),
    mutation("mcp.oauth.set", "Stores MCP OAuth state."),
    mutation("mcp.servers.create", "Creates an MCP server."),
    mutation("mcp.servers.delete", "Deletes an MCP server."),
    bounded("mcp.servers.getStatus", "MCP server status."),
    bounded("mcp.servers.list", "Configured MCP servers."),
    mutation("mcp.servers.restart", "Restarts an MCP server."),
    mutation("mcp.servers.toggle", "Enables or disables an MCP server."),
    mutation("mcp.servers.update", "Updates an MCP server."),
    mutation("mcp.testConnection", "Spawns an MCP server to test it."),
    bounded("media.mintTicket", "Short-lived signed ticket JSON for /media/<ticket> binary streaming."),
    bounded("metrics.getAgentStats", "Daemon-wide agent metrics."),
    bounded("models.list", "Model catalog."),
    mutation("note.add", "Appends to a note."),
    mutation("note.create", "Creates a note."),
    mutation("note.delete", "Deletes a note."),
    mutation("note.edit", "Edits a note."),
    mutation("note.editLines", "Edits note lines."),
    bounded("note.get", "One note."),
    bounded("note.getVersion", "One note version."),
    mutation("note.lineAttribution.computeNow", "Recomputes line attribution."),
    bounded("note.lineAttribution.load", "Line attribution of one note."),
    bounded("note.list", "Notes of one workspace."),
    bounded("note.listTasks", "Checkbox tasks of one note."),
    bounded("note.listVersions", "Version list of one note."),
    mutation("note.move", "Moves a note under a parent note or to the top level."),
    mutation("note.presence.update", "Updates note presence."),
    bounded("note.readAsset", "One asset as base64; with maxBytes (the app always sends it) a larger asset is sent without its bytes, which go through note.readAssetChunk. Older callers without maxBytes get the whole asset."),
    bulk("note.readAssetChunk", Some("length"), IMPORT_MAX_CHUNK_BYTES, "Offset-windowed asset read; length is capped at the transfer chunk size before base64."),
    mutation("note.restoreVersion", "Restores a note version."),
    mutation("note.saveAsset", "Saves a note asset."),
    mutation("note.setContent", "Replaces note content."),
    mutation("note.update", "Updates a note."),
    mutation("note.updateMetadata", "Updates note title and tags."),
    bounded("pairing.getInfo", "Pairing info."),
    bounded("pairing.getSelfInfo", "This host's pairing info."),
    mutation("plugin.install", "Installs a plugin from a folder or git URL."),
    bounded("plugin.list", "Installed plugins."),
    mutation("plugin.toggle", "Enables or disables a plugin."),
    mutation("plugin.uninstall", "Removes a plugin."),
    mutation("plugin.update", "Updates a plugin from its source."),
    mutation("pr.refresh", "Refreshes cached PR state from the forge."),
    mutation("prMonitor.cancel", "Cancels a PR monitor."),
    mutation("prMonitor.flush", "Flushes a PR monitor."),
    bounded("prMonitor.list", "PR monitors."),
    bounded("presence.snapshot", "Current presence."),
    mutation("presence.update", "Updates presence."),
    mutation("primitive.addAgentAction", "Adds a rich note block."),
    mutation("primitive.addCli", "Adds a rich note block."),
    mutation("primitive.addPatch", "Adds a rich note block."),
    mutation("primitive.addReference", "Adds a rich note block."),
    bounded("principal.list", "Known principals."),
    bounded("principal.me", "The calling principal."),
    mutation("principal.revokeSelf", "Revokes the caller's own access."),
    mutation("providers.authFlow.cancel", "Cancels a provider sign-in flow."),
    mutation(
        "providers.authFlow.deliverCallback",
        "Delivers a provider OAuth callback.",
    ),
    mutation("providers.authFlow.start", "Starts a provider sign-in flow."),
    bounded("providers.authFlow.status", "Active provider sign-in flow."),
    mutation(
        "providers.authFlow.submitCode",
        "Submits a provider sign-in code.",
    ),
    bounded("providers.catalog", "Provider catalog."),
    mutation("providers.profiles.create", "Writes provider profiles."),
    mutation("providers.profiles.delete", "Writes provider profiles."),
    bounded("providers.profiles.list", "Provider profiles."),
    mutation("providers.profiles.reorder", "Writes provider profiles."),
    mutation("providers.profiles.update", "Writes provider profiles."),
    mutation("providers.profiles.updateDefault", "Writes provider profiles."),
    mutation("push.createLink", "Registers with the push relay and mints a link token."),
    mutation("push.revokeLink", "Revokes the caller's push relay links."),
    bounded("push.status", "Push relay status for the caller."),
    bounded("remoteLinkTraffic.snapshot", "Captured executor-link traffic, bounded."),
    mutation("remoteLinkTraffic.start", "Starts capturing executor-link traffic."),
    mutation("remoteLinkTraffic.stop", "Stops and clears the executor-link traffic capture."),
    mutation("remoteMachines.add", "Adds an exposed machine after probing it."),
    bounded("remoteMachines.backendInfo", "This backend's id, name and certificate pin."),
    mutation("remoteMachines.claim", "Claims a node invite link and adds the machine."),
    bounded("remoteMachines.list", "Machines exposed to this backend."),
    bounded("remoteMachines.models", "Exposed machines' providers, sign-in status and model lists."),
    bounded("remoteMachines.order", "The user's order of the places agents run."),
    mutation("remoteMachines.refresh", "Dials a machine and refreshes its capabilities report."),
    mutation("remoteMachines.remove", "Removes an exposed machine."),
    mutation("remoteMachines.setOrder", "Saves the user's order of the places agents run."),
    mutation("remoteMachines.setRole", "Saves a runner's placement role (auto, overflow, or onRequest)."),
    mutation("remoteMachines.setStrategy", "Saves whether agents start in the user's order or on the least busy place."),
    mutation("remoteMachines.transferExport", "Exports runners, cloud entries, and order for copy-only transfer."),
    mutation("remoteMachines.transferImport", "Imports transferred runners, cloud entries, order, and saved hosts."),
    bounded("repo.list", "Known repositories."),
    mutation("repo.remove", "Removes a repository."),
    mutation("repo.warmCache", "Warms a repository cache."),
    mutation("repoConfig.ensureDir", "Creates the repo config directory."),
    bounded("repoConfig.get", "Repo config of one workspace."),
    bounded("repoConfig.has", "Whether a repo config exists."),
    mutation("repoConfig.save", "Saves the repo config."),
    bounded("rules.get", "One rules file."),
    bounded("rules.list", "Rules files."),
    mutation("rules.update", "Updates a rules file."),
    bounded("savedHosts.exportSecrets", "Saved hosts with bearer tokens, owner-only."),
    bounded("savedHosts.list", "Saved hosts metadata without tokens."),
    mutation("savedHosts.remove", "Deletes a saved host."),
    mutation("savedHosts.upsert", "Upserts or imports saved hosts."),
    mutation("script.archive", "Archives scripts."),
    mutation("script.create", "Creates a script."),
    bounded("script.get", "One script definition."),
    bounded("script.list", "Scripts of one workspace."),
    bounded("script.output", "Script output buffer page (maxLines, paginated)."),
    mutation("script.remove", "Removes a script."),
    mutation("script.restart", "Restarts a script."),
    mutation("script.restore", "Restores scripts."),
    mutation("script.run", "Runs a script."),
    mutation("script.start", "Starts a script."),
    bounded("script.status", "Script runtime state."),
    mutation("script.stop", "Stops a script."),
    mutation("scriptMonitor.cancel", "Cancels a script monitor."),
    mutation("scriptMonitor.cancelRun", "Cancels a monitored run."),
    bounded("scriptMonitor.get", "One script monitor."),
    bounded("scriptMonitor.list", "Script monitors."),
    mutation("search.cancel", "Cancels a running search."),
    bounded("search.codebase", "Codebase search hits."),
    bounded("search.events", "Event search hits."),
    bounded("search.fileNames", "File-name search hits."),
    bounded("search.inFiles", "In-file search hits."),
    bounded("search.messages", "Message search hits."),
    bounded("search.notes", "Note search hits."),
    mutation("secret.dismiss", "Dismisses a secret request."),
    mutation("secret.forget", "Forgets a secret."),
    bounded("secret.list", "Secret names, never values."),
    mutation("secret.provide", "Provides a secret."),
    mutation("sentry.assignIssue", "Assigns a Sentry issue."),
    bounded("sentry.authStatus", "Local Sentry credential status."),
    proxy("sentry.getIssue", None, "One Sentry issue. Single object, no page."),
    mutation("sentry.ignoreIssue", "Ignores a Sentry issue."),
    proxy("sentry.listIssues", Some("limit"), "Sentry issues. One Sentry page."),
    proxy("sentry.listProjects", Some("limit"), "Sentry projects. One Sentry page."),
    mutation("sentry.resolveIssue", "Resolves a Sentry issue."),
    proxy("sentry.searchIssues", Some("limit"), "Sentry issue search results. One Sentry page."),
    bounded("server.pairingInfo", "Server pairing info."),
    mutation("server.rotateToken", "Rotates the server token."),
    bounded("settings.get", "One setting."),
    bounded("settings.list", "All settings."),
    mutation("settings.reset", "Resets settings."),
    mutation("settings.update", "Updates settings."),
    bounded("skill.list", "Available skills."),
    bounded("skill.read", "One skill file, at most 256 KiB."),
    bounded("sourceControl.authStatus", "Local forge credential status."),
    mutation("sourceControl.cancelAuth", "Cancels a forge sign-in."),
    proxy("sourceControl.checkout.branches", Some("limit"), "Forge branches. One forge page."),
    mutation("sourceControl.checkout.capture", "Leases a checkout read session."),
    mutation("sourceControl.checkout.createProject", "Creates a GitLab project with an initial commit."),
    proxy("sourceControl.checkout.namespaces", Some("limit"), "Forge namespaces. One forge page."),
    proxy("sourceControl.checkout.project", None, "One forge project. Single object, no page."),
    proxy("sourceControl.checkout.projects", Some("limit"), "Forge projects. One forge page."),
    mutation("sourceControl.checkout.release", "Releases a checkout read session."),
    proxy("sourceControl.checkout.repoConfig", None, "Repository config at a fixed SHA. Single object, no page."),
    mutation("sourceControl.checkout.warm", "Warms a checkout cache."),
    mutation("sourceControl.connect", "Starts a forge sign-in."),
    proxy("sourceControl.getUser", None, "The signed-in forge user. Single object, no page."),
    bounded("sourceControl.gitlab.childGit.get", "The GitLab child-git setting."),
    mutation("sourceControl.gitlab.childGit.set", "Sets the GitLab child-git setting."),
    mutation("sourceControl.identityProof.create", "Creates a forge identity proof."),
    mutation("sourceControl.identityProof.delete", "Deletes a forge identity proof."),
    mutation("sourceControl.read.capture", "Leases a review read session."),
    mutation("sourceControl.read.captureScoped", "Leases a scoped review read session."),
    proxy("sourceControl.read.detail", None, "One PR or MR. Single object, no page."),
    proxy("sourceControl.read.detailScoped", None, "One scoped PR or MR. Single object, no page."),
    proxy("sourceControl.read.discussions", Some("page.limit"), "PR or MR discussions. One forge page."),
    proxy("sourceControl.read.list", Some("page.limit"), "Forge PRs or MRs. One forge page."),
    mutation("sourceControl.read.release", "Releases a review read session."),
    mutation("sourceControl.read.releaseScoped", "Releases a scoped review read session."),
    bounded("sourceControl.read.resolveKnownRepository", "Resolves a repository against known roots."),
    mutation("sourceControl.revoke", "Revokes a forge credential."),
    mutation("specialist.create", "Creates a specialist."),
    mutation("specialist.delete", "Deletes a specialist."),
    mutation("specialist.edit", "Edits a specialist."),
    bounded("specialist.get", "One specialist."),
    bounded("specialist.list", "Specialist catalog."),
    bounded("stats.getRateHistory", "Rate-limit history."),
    bounded("stats.getUsage", "Usage counters."),
    mutation("storage.delete", "Deletes prioritized storage items."),
    mutation("storage.runCleanup", "Runs proactive storage cleanup."),
    mutation("storage.scan", "Triggers a background storage scan."),
    bounded("storage.status", "Disk space history and reclaimable storage inventory."),
    bounded("system.capabilities", "Daemon capability flags."),
    bounded("system.gitCredential", "One scoped git credential for the helper."),
    mutation("system.requestUpdate", "Requests a daemon update."),
    mutation("system.shutdown", "Shuts the daemon down."),
    bounded("system.startupStatus", "Startup progress."),
    bounded("system.status", "Daemon status."),
    mutation("task.assignAgent", "Writes task state."),
    mutation("task.convertBlocks", "Writes task state."),
    mutation("task.createPrerequisite", "Writes task state."),
    bounded("task.get", "One task."),
    bounded("task.getMyTask", "One task with metadata."),
    mutation("task.linkAgent", "Writes task state."),
    bounded("task.list", "Tasks of one workspace."),
    bounded("task.listAgentLinks", "Task-agent links."),
    mutation("task.markAsTask", "Writes task state."),
    mutation("task.removeAgentFromAllTasks", "Writes task state."),
    mutation("task.setRelations", "Writes task state."),
    mutation("task.unlinkAgent", "Writes task state."),
    mutation("task.update", "Writes task state."),
    mutation("task.updateNoteStatus", "Writes task state."),
    mutation("task.updateStatus", "Writes task state."),
    mutation("terminal.create", "Spawns a terminal."),
    bounded("terminal.getBuffer", "Scrollback replay on every terminal open or reconnect, so a normal operation, not a download. maxBytes keeps the tail, but an omitted or negative maxBytes returns the whole ring, which defaults to 512 KiB and an ACP terminal's outputByteLimit sets without a clamp. A known budget offender until maxBytes gets a default and maximum."),
    mutation("terminal.kill", "Kills a terminal."),
    bounded("terminal.list", "Terminals of one workspace."),
    bounded("terminal.readOutput", "Terminal output page (maxLines, paginated)."),
    mutation("terminal.resize", "Resizes a terminal."),
    bounded("terminal.targets", "Terminal target rows of one workspace."),
    mutation("terminal.write", "Writes terminal input."),
    bounded("unsloth.status", "Local model server status."),
    mutation("unsloth.stop", "Stops local model servers, or one model's server."),
    bounded("voice.getWorkspaceVocabulary", "Workspace vocabulary hints."),
    mutation("voice.transcribe", "Transcribes audio with a model; spends tokens."),
    mutation("voice.whisperModels.delete", "Deletes a local Whisper model file."),
    mutation("voice.whisperModels.download", "Starts a local Whisper model download."),
    bounded("voice.whisperModels.list", "The fixed local Whisper model catalog with download state."),
    mutation("workspace.archive", "Archives a workspace."),
    mutation("workspace.cancelDelete", "Cancels a workspace deletion."),
    mutation("workspace.cleanup", "Cleans up workspace files."),
    mutation("workspace.create", "Creates a workspace."),
    mutation("workspace.delete", "Deletes a workspace."),
    bounded("workspace.detectProjectType", "Detected project type."),
    bounded("workspace.diskUsage", "Workspace disk usage."),
    mutation("workspace.dismissAttention", "Clears an attention flag."),
    mutation("workspace.export.abort", "Aborts an export."),
    mutation("workspace.export.finalize", "Finalizes an export."),
    bulk("workspace.export.read", None, IMPORT_MAX_CHUNK_BYTES, "One export chunk; seq only selects which chunk. The server cuts chunks at the fixed transfer chunk cap before base64, and no request param changes it."),
    mutation("workspace.export.start", "Starts an export."),
    bounded("workspace.findByPullRequest", "Workspaces for one PR."),
    bounded("workspace.findRepositories", "Repositories under a path."),
    bounded("workspace.generateSetupScript", "Template setup script draft; not persisted."),
    bounded("workspace.get", "One workspace."),
    bounded("workspace.getAutoCommit", "Auto-commit setting."),
    bounded("workspace.getContext", "Workspace context."),
    bounded("workspace.getPrimaryClient", "Pinned primary client."),
    bounded("workspace.getSetupScript", "Saved setup script."),
    bounded("workspace.getTokenUsage", "Workspace token usage."),
    bounded("workspace.getUiContext", "Workspace UI context."),
    mutation("workspace.import.abort", "Aborts an import."),
    mutation("workspace.import.begin", "Starts an import."),
    mutation("workspace.import.chunk", "Uploads one import chunk."),
    mutation("workspace.import.commit", "Completes an import."),
    mutation("workspace.initializeRepository", "Initializes a repository."),
    mutation("workspace.invite.create", "Creates a workspace invite."),
    bounded("workspace.invite.list", "Workspace invites."),
    mutation("workspace.invite.revoke", "Revokes a workspace invite."),
    bounded("workspace.list", "Workspaces."),
    bounded("workspace.listPullRequests", "Merged pull requests for one workspace."),
    bounded("workspace.localChanges", "Local change summary."),
    mutation("workspace.markSeen", "Marks a workspace seen."),
    mutation("workspace.members.add", "Adds a member."),
    mutation("workspace.members.leave", "Leaves a workspace."),
    bounded("workspace.members.list", "Workspace members."),
    mutation("workspace.members.remove", "Removes a member."),
    mutation("workspace.members.setRole", "Sets a member role."),
    bounded("workspace.repositoryContext", "Repository context of one workspace."),
    mutation("workspace.repositoryContext.capture", "Leases a repository-context session."),
    mutation("workspace.repositoryContext.release", "Releases a repository-context session."),
    mutation("workspace.repositorySelection.capture", "Leases a repository-selection session."),
    mutation("workspace.repositorySelection.reconcile", "Reconciles the repository selection."),
    mutation("workspace.repositorySelection.release", "Releases a repository-selection session."),
    mutation("workspace.repositorySelection.reset", "Resets the repository selection."),
    mutation("workspace.repositorySelection.save", "Saves the repository selection."),
    mutation("workspace.restore", "Restores a workspace."),
    mutation("workspace.retire", "Retires a workspace."),
    mutation("workspace.saveSetupScript", "Saves the setup script."),
    mutation("workspace.setAutoCommit", "Sets auto-commit."),
    mutation("workspace.setHome", "Starts a move of the workspace's home."),
    mutation("workspace.setPrimaryClient", "Pins the primary client."),
    bounded("workspace.transfer.plan", "Transfer plan preview."),
    mutation("workspace.unarchive", "Unarchives a workspace."),
    mutation("workspace.update", "Updates a workspace."),
    mutation("workspace.updateContext", "Updates workspace context."),
    mutation("workspace.updateUiContext", "Updates UI context."),
];

/// Every subscription method whose subscribe sends a seq-0 snapshot (the
/// initial state, `subscription.push { kind: "snapshot", seq: 0 }`), with
/// what that snapshot holds. The payload sweep subscribes to each on the
/// large fixture. A golden in `catalog/tests.rs` fails when a `*.subscribe`
/// method is neither listed here nor named as snapshot-free.
pub const SNAPSHOT_CHANNELS: &[(&str, &str)] = &[
    (
        "agent.subscribe",
        "Collection channel (no eventTypes): agent rows of one workspace.",
    ),
    (
        "agent.workers.subscribe",
        "Background workers of one agent.",
    ),
    (
        "chat.subscribe",
        "Newest conversation page of one agent (default 20 messages, at most 200).",
    ),
    ("comment.subscribe", "Comment threads of one note."),
    ("note.presence.subscribe", "Current viewers of one note."),
    (
        "note.subscribe",
        "Note rows of one workspace (full or slim projection).",
    ),
    (
        "presence.focus.subscribe",
        "Focus presence of one workspace.",
    ),
    ("task.subscribe", "Task rows of one workspace."),
    (
        "workspace.subscribe",
        "Workspace rows visible to the caller.",
    ),
];

/// `*.subscribe` methods whose subscribe sends **no** seq-0 snapshot. Every
/// other subscribe method must be in [`SNAPSHOT_CHANNELS`].
pub(crate) const SNAPSHOT_FREE_SUBSCRIBE_METHODS: &[&str] = &[
    // The event stream only tails live events; there is no initial state.
    "events.subscribe",
];

/// Whether `method` is in [`ROUTER_METHODS`] or [`FASTPATH_METHODS`].
#[must_use]
pub(crate) const fn is_router_or_fastpath(method: &str) -> bool {
    crate::policy_assert::contains_sorted(ROUTER_METHODS, method)
        || crate::policy_assert::contains_sorted(FASTPATH_METHODS, method)
}

/// Whether `method` is in the client-callable universe (router, fast path, or
/// subscription channel).
#[must_use]
pub(crate) const fn is_client_callable(method: &str) -> bool {
    is_router_or_fastpath(method)
        || crate::policy_assert::contains_sorted(SUBSCRIPTION_CHANNEL_METHODS, method)
}

/// Binary search for `method` in [`PAYLOAD_CLASSES`].
#[must_use]
pub(crate) const fn find_payload_class(method: &str) -> Option<usize> {
    let mut lo = 0;
    let mut hi = PAYLOAD_CLASSES.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match crate::policy_assert::cmp_str(PAYLOAD_CLASSES[mid].method, method) {
            core::cmp::Ordering::Less => lo = mid + 1,
            core::cmp::Ordering::Greater => hi = mid,
            core::cmp::Ordering::Equal => return Some(mid),
        }
    }
    None
}

const fn is_alias(method: &str) -> bool {
    let mut i = 0;
    while i < METHOD_ALIASES.len() {
        if crate::policy_assert::str_eq(METHOD_ALIASES[i].0, method) {
            return true;
        }
        i += 1;
    }
    false
}

const fn aliases_are_valid() -> bool {
    let mut i = 0;
    while i < METHOD_ALIASES.len() {
        let (alias, canonical) = METHOD_ALIASES[i];
        if !crate::policy_assert::contains_sorted(ROUTER_METHODS, canonical)
            || is_router_or_fastpath(alias)
        {
            return false;
        }
        let mut j = i + 1;
        while j < METHOD_ALIASES.len() {
            if crate::policy_assert::str_eq(alias, METHOD_ALIASES[j].0) {
                return false;
            }
            j += 1;
        }
        i += 1;
    }
    true
}

const fn payload_classes_strictly_sorted_and_explained() -> bool {
    let mut i = 0;
    while i < PAYLOAD_CLASSES.len() {
        if crate::policy_assert::str_is_blank(PAYLOAD_CLASSES[i].reason) {
            return false;
        }
        if i > 0
            && !matches!(
                crate::policy_assert::cmp_str(
                    PAYLOAD_CLASSES[i - 1].method,
                    PAYLOAD_CLASSES[i].method,
                ),
                core::cmp::Ordering::Less
            )
        {
            return false;
        }
        i += 1;
    }
    true
}

const fn all_in_payload_classes(methods: &[&str]) -> bool {
    let mut i = 0;
    while i < methods.len() {
        if find_payload_class(methods[i]).is_none() {
            return false;
        }
        i += 1;
    }
    true
}

const fn payload_classes_only_cataloged() -> bool {
    let mut i = 0;
    while i < PAYLOAD_CLASSES.len() {
        if !is_router_or_fastpath(PAYLOAD_CLASSES[i].method) {
            return false;
        }
        i += 1;
    }
    true
}

const fn payload_class_params_valid() -> bool {
    let mut i = 0;
    while i < PAYLOAD_CLASSES.len() {
        let row = PAYLOAD_CLASSES[i];
        match row.class {
            PayloadClass::BulkTransfer {
                cap_param,
                max_bytes,
            } => {
                if max_bytes <= READ_PAYLOAD_BUDGET_BYTES
                    || max_bytes > crate::MAX_OUTBOUND_MESSAGE_BYTES
                {
                    return false;
                }
                if let Some(param) = cap_param {
                    if crate::policy_assert::str_is_blank(param) {
                        return false;
                    }
                }
            }
            PayloadClass::ExternalProxy { page_param } => {
                let valid_ns = crate::policy_assert::str_starts_with(row.method, "github.")
                    || crate::policy_assert::str_starts_with(row.method, "linear.")
                    || crate::policy_assert::str_starts_with(row.method, "sentry.")
                    || crate::policy_assert::str_starts_with(row.method, "sourceControl.");
                if !valid_ns {
                    return false;
                }
                if let Some(param) = page_param {
                    if crate::policy_assert::str_is_blank(param) {
                        return false;
                    }
                }
            }
            PayloadClass::BoundedRead | PayloadClass::Subscription | PayloadClass::Mutation => {}
        }
        i += 1;
    }
    true
}

const fn all_pairs_client_callable_and_canonical(items: &[(&str, &str)]) -> bool {
    let mut i = 0;
    while i < items.len() {
        let method = items[i].0;
        if !is_client_callable(method) || is_alias(method) {
            return false;
        }
        i += 1;
    }
    true
}

const fn all_router_or_fastpath(items: &[&str]) -> bool {
    let mut i = 0;
    while i < items.len() {
        if !is_router_or_fastpath(items[i]) {
            return false;
        }
        i += 1;
    }
    true
}

const fn all_pairs_in_payload_classes(items: &[(&str, &str)]) -> bool {
    let mut i = 0;
    while i < items.len() {
        if find_payload_class(items[i].0).is_none() {
            return false;
        }
        i += 1;
    }
    true
}

const fn no_app_session_methods(items: &[&str]) -> bool {
    let mut i = 0;
    while i < items.len() {
        if crate::policy_assert::str_starts_with(items[i], "app.session.") {
            return false;
        }
        i += 1;
    }
    true
}

const fn all_subscribe_methods_classified(items: &[&str]) -> bool {
    let mut i = 0;
    while i < items.len() {
        let method = items[i];
        if crate::policy_assert::str_ends_with(method, ".subscribe")
            && crate::policy_assert::find_sorted_pair(SNAPSHOT_CHANNELS, method).is_none()
            && !crate::policy_assert::contains_sorted(SNAPSHOT_FREE_SUBSCRIBE_METHODS, method)
        {
            return false;
        }
        i += 1;
    }
    true
}

const fn snapshot_entries_valid() -> bool {
    let mut i = 0;
    while i < SNAPSHOT_CHANNELS.len() {
        let method = SNAPSHOT_CHANNELS[i].0;
        if !is_client_callable(method) || !crate::policy_assert::str_ends_with(method, ".subscribe")
        {
            return false;
        }
        if let Some(idx) = find_payload_class(method) {
            if !matches!(PAYLOAD_CLASSES[idx].class, PayloadClass::Subscription) {
                return false;
            }
        }
        i += 1;
    }
    let mut j = 0;
    while j < SNAPSHOT_FREE_SUBSCRIBE_METHODS.len() {
        let method = SNAPSHOT_FREE_SUBSCRIBE_METHODS[j];
        if !is_client_callable(method) || !crate::policy_assert::str_ends_with(method, ".subscribe")
        {
            return false;
        }
        j += 1;
    }
    true
}

const _: () = {
    use crate::policy_assert::{
        all_notes_non_blank, are_disjoint_sorted, is_strictly_sorted, is_strictly_sorted_pairs,
        is_subset_sorted, pairs_disjoint_from_sorted, pairs_disjoint_sorted,
    };

    assert!(
        is_strictly_sorted(ROUTER_METHODS),
        "catalog.rs: ROUTER_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        is_strictly_sorted(FASTPATH_METHODS),
        "catalog.rs: FASTPATH_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        is_strictly_sorted(SUBSCRIPTION_CHANNEL_METHODS),
        "catalog.rs: SUBSCRIPTION_CHANNEL_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        is_strictly_sorted(REVERSE_METHODS),
        "catalog.rs: REVERSE_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        are_disjoint_sorted(ROUTER_METHODS, FASTPATH_METHODS),
        "catalog.rs: ROUTER_METHODS and FASTPATH_METHODS must not overlap"
    );
    assert!(
        are_disjoint_sorted(FASTPATH_METHODS, SUBSCRIPTION_CHANNEL_METHODS),
        "catalog.rs: FASTPATH_METHODS and SUBSCRIPTION_CHANNEL_METHODS must not overlap"
    );
    assert!(
        aliases_are_valid(),
        "catalog.rs: METHOD_ALIASES must have unique aliases pointing to ROUTER_METHODS"
    );

    assert!(
        payload_classes_strictly_sorted_and_explained(),
        "catalog.rs: PAYLOAD_CLASSES must be strictly sorted with no duplicates and non-blank reasons"
    );
    assert!(
        all_in_payload_classes(ROUTER_METHODS),
        "catalog.rs: every ROUTER_METHODS entry must be classified in PAYLOAD_CLASSES"
    );
    assert!(
        all_in_payload_classes(FASTPATH_METHODS),
        "catalog.rs: every FASTPATH_METHODS entry must be classified in PAYLOAD_CLASSES"
    );
    assert!(
        payload_classes_only_cataloged(),
        "catalog.rs: PAYLOAD_CLASSES contains a stale method not in ROUTER_METHODS or FASTPATH_METHODS"
    );
    assert!(
        payload_class_params_valid(),
        "catalog.rs: PAYLOAD_CLASSES BulkTransfer/ExternalProxy parameters are invalid"
    );

    assert!(
        is_strictly_sorted_pairs(COLLABORATOR_METHODS) && all_notes_non_blank(COLLABORATOR_METHODS),
        "catalog.rs: COLLABORATOR_METHODS must be strictly sorted with no duplicates and non-blank vetting notes"
    );
    assert!(
        all_pairs_client_callable_and_canonical(COLLABORATOR_METHODS),
        "catalog.rs: every COLLABORATOR_METHODS entry must be a canonical client-callable method"
    );
    assert!(
        pairs_disjoint_from_sorted(COLLABORATOR_METHODS, REVERSE_METHODS),
        "catalog.rs: COLLABORATOR_METHODS must not list any REVERSE_METHODS entry"
    );

    assert!(
        is_strictly_sorted(MEMBER_METHODS),
        "catalog.rs: MEMBER_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        all_router_or_fastpath(MEMBER_METHODS),
        "catalog.rs: every MEMBER_METHODS entry must be in ROUTER_METHODS or FASTPATH_METHODS"
    );
    assert!(
        pairs_disjoint_from_sorted(COLLABORATOR_METHODS, MEMBER_METHODS),
        "catalog.rs: MEMBER_METHODS must be disjoint from COLLABORATOR_METHODS"
    );

    assert!(
        is_strictly_sorted(APP_LEVEL1_METHODS)
            && is_strictly_sorted(APP_LEVEL2_METHODS)
            && is_strictly_sorted(APP_LEVEL3_METHODS),
        "catalog.rs: APP_LEVEL1/2/3_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        is_subset_sorted(APP_LEVEL1_METHODS, ROUTER_METHODS)
            && is_subset_sorted(APP_LEVEL2_METHODS, ROUTER_METHODS)
            && is_subset_sorted(APP_LEVEL3_METHODS, ROUTER_METHODS),
        "catalog.rs: every APP_LEVEL1/2/3_METHODS entry must be in ROUTER_METHODS"
    );
    assert!(
        no_app_session_methods(APP_LEVEL1_METHODS)
            && no_app_session_methods(APP_LEVEL2_METHODS)
            && no_app_session_methods(APP_LEVEL3_METHODS),
        "catalog.rs: app allowlists must not contain app.session.* methods"
    );
    assert!(
        is_subset_sorted(APP_LEVEL1_METHODS, APP_LEVEL2_METHODS)
            && is_subset_sorted(APP_LEVEL2_METHODS, APP_LEVEL3_METHODS),
        "catalog.rs: APP_LEVEL1_METHODS <= APP_LEVEL2_METHODS <= APP_LEVEL3_METHODS must hold"
    );

    assert!(
        is_strictly_sorted_pairs(AGENT_FORBIDDEN_METHODS)
            && all_notes_non_blank(AGENT_FORBIDDEN_METHODS),
        "catalog.rs: AGENT_FORBIDDEN_METHODS must be strictly sorted with no duplicates and non-blank reasons"
    );
    assert!(
        is_strictly_sorted_pairs(AGENT_UNSUPPORTED_METHODS)
            && all_notes_non_blank(AGENT_UNSUPPORTED_METHODS),
        "catalog.rs: AGENT_UNSUPPORTED_METHODS must be strictly sorted with no duplicates and non-blank reasons"
    );
    assert!(
        all_pairs_in_payload_classes(AGENT_FORBIDDEN_METHODS)
            && all_pairs_in_payload_classes(AGENT_UNSUPPORTED_METHODS),
        "catalog.rs: every AGENT_FORBIDDEN_METHODS / AGENT_UNSUPPORTED_METHODS entry must be in PAYLOAD_CLASSES"
    );
    assert!(
        pairs_disjoint_sorted(AGENT_FORBIDDEN_METHODS, AGENT_UNSUPPORTED_METHODS),
        "catalog.rs: AGENT_FORBIDDEN_METHODS and AGENT_UNSUPPORTED_METHODS must not overlap"
    );

    assert!(
        is_strictly_sorted_pairs(NODE_MODE_METHODS) && all_notes_non_blank(NODE_MODE_METHODS),
        "catalog.rs: NODE_MODE_METHODS must be strictly sorted with no duplicates and non-blank notes"
    );
    assert!(
        all_pairs_client_callable_and_canonical(NODE_MODE_METHODS),
        "catalog.rs: every NODE_MODE_METHODS entry must be a canonical client-callable method"
    );
    assert!(
        pairs_disjoint_from_sorted(NODE_MODE_METHODS, REVERSE_METHODS),
        "catalog.rs: NODE_MODE_METHODS must not list any REVERSE_METHODS entry"
    );

    assert!(
        is_strictly_sorted_pairs(SNAPSHOT_CHANNELS) && all_notes_non_blank(SNAPSHOT_CHANNELS),
        "catalog.rs: SNAPSHOT_CHANNELS must be strictly sorted with no duplicates and non-blank notes"
    );
    assert!(
        is_strictly_sorted(SNAPSHOT_FREE_SUBSCRIBE_METHODS),
        "catalog.rs: SNAPSHOT_FREE_SUBSCRIBE_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        pairs_disjoint_from_sorted(SNAPSHOT_CHANNELS, SNAPSHOT_FREE_SUBSCRIBE_METHODS),
        "catalog.rs: SNAPSHOT_CHANNELS and SNAPSHOT_FREE_SUBSCRIBE_METHODS must not overlap"
    );
    assert!(
        snapshot_entries_valid(),
        "catalog.rs: every SNAPSHOT_CHANNELS / SNAPSHOT_FREE_SUBSCRIBE_METHODS entry must be a client-callable *.subscribe method"
    );
    assert!(
        all_subscribe_methods_classified(ROUTER_METHODS)
            && all_subscribe_methods_classified(FASTPATH_METHODS)
            && all_subscribe_methods_classified(SUBSCRIPTION_CHANNEL_METHODS),
        "catalog.rs: every *.subscribe method must be listed in SNAPSHOT_CHANNELS or SNAPSHOT_FREE_SUBSCRIBE_METHODS"
    );
};
