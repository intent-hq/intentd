//! Read-only gate for retired workspaces (PROTOCOL §5.1 "Retired
//! workspaces"): **every** mutating router call scoped to a retired
//! workspace fails with `-32602 { code: "workspace-retired", workspaceId }`
//! and writes nothing — database-only writes (notes, tasks, comments,
//! primitives, context, settings, `workspace.update`) as well as calls that
//! need the deleted folder.
//!
//! The gate runs at the RPC front door before dispatch. A call is scoped to
//! a workspace by its `workspaceId` param, or by its `agentId` param (the
//! agent's workspace). Only methods in [`RETIRED_GATED_METHODS`] pay the one
//! store lookup; reads, daemon-global methods and the documented exceptions
//! ([`RETIRED_EXEMPT_METHODS`]) never do. Every router method must be
//! classified in exactly one list (enforced at compile time and by the test
//! below), so a new method cannot silently bypass the gate.

use intent_core::{AgentId, Error, WorkspaceApi, WorkspaceId};
use serde_json::{Map, Value};

/// Workspace- or agent-scoped mutations refused on a retired workspace.
pub(crate) const RETIRED_GATED_METHODS: &[&str] = &[
    "accept-changes.addRemote",
    "accept-changes.execute",
    "accept-changes.mergePR",
    "accept-changes.prepare",
    "accept-changes.reconcile",
    "accept-changes.release",
    "agent.appendMessage",
    "agent.cancelDelete",
    "agent.cancelSubscriptions",
    "agent.compact",
    "agent.create",
    "agent.delegate",
    "agent.delete",
    "agent.dismissQuestions",
    "agent.editAndRegenerate",
    "agent.editQueuedMessage",
    "agent.handOff",
    "agent.importSession",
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
    "agent.sendQueuedMessageNow",
    "agent.sendQueuedMessagesNow",
    "agent.sendToTask",
    "agent.setGoal",
    "agent.setModel",
    "agent.stop",
    "agent.update",
    "agent.wakeOrCreate",
    "app.install",
    "comment.add",
    "comment.delete",
    "comment.resolveThread",
    "comment.respond",
    "desktop.respondPermission",
    "desktop.setPermission",
    "discussion.delete",
    "discussion.react",
    "discussion.rename",
    "discussion.retryAgent",
    "discussion.send",
    "discussion.stopAgent",
    "file-tracking.stage",
    "file-tracking.unstage",
    "file.attachmentUpload.abort",
    "file.attachmentUpload.begin",
    "file.attachmentUpload.chunk",
    "file.attachmentUpload.commit",
    "file.delete",
    "file.mkdir",
    "file.placeAttachment",
    "file.rename",
    "file.write",
    "git.agentCommit",
    "git.checkoutBranch",
    "git.createBranch",
    "git.discard",
    "git.fetch",
    "git.pull",
    "git.push",
    "git.removeLockFile",
    "git.renameBranch",
    "git.stage",
    "git.stageHunk",
    "git.unstage",
    "git.unstageHunk",
    "hook.cancel",
    "hook.runNow",
    "note.add",
    "note.create",
    "note.delete",
    "note.edit",
    "note.editLines",
    "note.lineAttribution.computeNow",
    "note.move",
    "note.restoreVersion",
    "note.saveAsset",
    "note.setContent",
    "note.update",
    "note.updateMetadata",
    "pr.refresh",
    "prMonitor.cancel",
    "prMonitor.flush",
    "primitive.addAgentAction",
    "primitive.addCli",
    "primitive.addPatch",
    "primitive.addReference",
    "repoConfig.ensureDir",
    "repoConfig.save",
    "rules.update",
    "script.archive",
    "script.create",
    "script.remove",
    "script.restart",
    "script.restore",
    "script.run",
    "script.start",
    "script.stop",
    "scriptMonitor.cancel",
    "scriptMonitor.cancelRun",
    "secret.dismiss",
    "secret.provide",
    "settings.reset",
    "settings.update",
    "specialist.create",
    "specialist.delete",
    "specialist.edit",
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
    "terminal.create",
    "terminal.kill",
    "terminal.resize",
    "terminal.write",
    "workspace.archive",
    "workspace.cleanup",
    "workspace.export.abort",
    "workspace.export.finalize",
    "workspace.export.start",
    "workspace.generateSetupScript",
    "workspace.initializeRepository",
    "workspace.invite.revoke",
    "workspace.members.add",
    "workspace.members.leave",
    "workspace.members.remove",
    "workspace.members.setRole",
    "workspace.repositorySelection.reconcile",
    "workspace.repositorySelection.release",
    "workspace.repositorySelection.reset",
    "workspace.repositorySelection.save",
    "workspace.saveSetupScript",
    "workspace.setAutoCommit",
    "workspace.setHome",
    "workspace.setPrimaryClient",
    "workspace.update",
    "workspace.updateContext",
    "workspace.updateUiContext",
];

/// Mutations allowed on a retired workspace: delete / cancelDelete, the
/// revive triggers (`workspace.unarchive`, `workspace.restore`, a user
/// message via `agent.sendMessage`), the idempotent `workspace.retire`,
/// `desktop.revoke` (ending desktop control must always work), and
/// per-viewer bookkeeping that changes no workspace content.
pub(crate) const RETIRED_EXEMPT_METHODS: &[&str] = &[
    "agent.markSeen",
    "agent.sendMessage",
    "desktop.revoke",
    "workspace.cancelDelete",
    "workspace.delete",
    "workspace.dismissAttention",
    "workspace.markSeen",
    "workspace.restore",
    "workspace.retire",
    "workspace.unarchive",
];

/// Reads and daemon-global methods (no workspace content to protect): never
/// gated. Listed so compile-time and test classification checks cover every method.
pub(crate) const RETIRED_UNGATED_METHODS: &[&str] = &[
    "accept-changes.getStatus",
    "agent.completeOnce",
    "agent.diagnostics",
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
    "agent.importableSessions.list",
    "agent.list",
    "agent.listActive",
    "agent.listInterrupted",
    "agent.listUserMessages",
    "agent.memoryUsage",
    "agent.pendingPermissions",
    "agent.rpcMethods",
    "agent.subscribe",
    "agent.summary",
    "agent.unsubscribe",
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
    "comment.getThread",
    "comment.list",
    "crossWorkspace.listNotes",
    "crossWorkspace.listSiblings",
    "crossWorkspace.readNote",
    "debug.sampleStacks",
    "desktop.getState",
    "desktop.pushFrame",
    "discussion.conversations",
    "discussion.list",
    "discussion.recipients",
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
    "file.exists",
    "file.getAttachmentInfo",
    "file.list",
    "file.read",
    "file.readChunk",
    "file.stat",
    "file.tree",
    "git.branchDiff",
    "git.branchStatus",
    "git.changes",
    "git.checkMergeConflicts",
    "git.clone",
    "git.commitDetails",
    "git.commits",
    "git.diffs",
    "git.getBranches",
    "git.getConfig",
    "git.getRemoteUrl",
    "git.numstat",
    "git.showFile",
    "git.showFileChunk",
    "git.status",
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
    "hook.list",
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
    "note.get",
    "note.getVersion",
    "note.lineAttribution.load",
    "note.list",
    "note.listTasks",
    "note.listVersions",
    "note.readAsset",
    "note.readAssetChunk",
    "plugin.install",
    "plugin.list",
    "plugin.toggle",
    "plugin.uninstall",
    "plugin.update",
    "prMonitor.list",
    "presence.snapshot",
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
    "repoConfig.get",
    "repoConfig.has",
    "rules.get",
    "rules.list",
    "savedHosts.exportSecrets",
    "savedHosts.list",
    "savedHosts.remove",
    "savedHosts.upsert",
    "script.get",
    "script.list",
    "script.output",
    "script.status",
    "scriptMonitor.get",
    "scriptMonitor.list",
    "search.cancel",
    "search.codebase",
    "search.events",
    "search.fileNames",
    "search.inFiles",
    "search.messages",
    "search.notes",
    "secret.forget",
    "secret.list",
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
    "specialist.get",
    "specialist.list",
    "stats.getRateHistory",
    "stats.getUsage",
    "storage.delete",
    "storage.runCleanup",
    "storage.scan",
    "storage.status",
    "system.capabilities",
    "task.get",
    "task.getMyTask",
    "task.list",
    "task.listAgentLinks",
    "terminal.getBuffer",
    "terminal.list",
    "terminal.readOutput",
    "terminal.targets",
    "unsloth.status",
    "unsloth.stop",
    "voice.getWorkspaceVocabulary",
    "voice.transcribe",
    "voice.whisperModels.delete",
    "voice.whisperModels.download",
    "voice.whisperModels.list",
    "workspace.create",
    "workspace.detectProjectType",
    "workspace.diskUsage",
    "workspace.export.read",
    "workspace.findByPullRequest",
    "workspace.findRepositories",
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
    "workspace.invite.list",
    "workspace.list",
    "workspace.listPullRequests",
    "workspace.localChanges",
    "workspace.members.list",
    "workspace.repositoryContext",
    "workspace.repositoryContext.capture",
    "workspace.repositoryContext.release",
    "workspace.repositorySelection.capture",
    "workspace.transfer.plan",
];

const _: () = {
    use crate::catalog::ROUTER_METHODS;
    use crate::policy_assert::{
        are_disjoint_sorted, is_strictly_sorted, is_subset_of_three_sorted, is_subset_sorted,
    };

    assert!(
        is_strictly_sorted(RETIRED_GATED_METHODS),
        "retired_gate.rs: RETIRED_GATED_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        is_strictly_sorted(RETIRED_EXEMPT_METHODS),
        "retired_gate.rs: RETIRED_EXEMPT_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        is_strictly_sorted(RETIRED_UNGATED_METHODS),
        "retired_gate.rs: RETIRED_UNGATED_METHODS must be strictly sorted with no duplicates"
    );
    assert!(
        are_disjoint_sorted(RETIRED_GATED_METHODS, RETIRED_EXEMPT_METHODS)
            && are_disjoint_sorted(RETIRED_GATED_METHODS, RETIRED_UNGATED_METHODS)
            && are_disjoint_sorted(RETIRED_EXEMPT_METHODS, RETIRED_UNGATED_METHODS),
        "retired_gate.rs: a router method is classified in more than one of RETIRED_GATED_METHODS, RETIRED_EXEMPT_METHODS, and RETIRED_UNGATED_METHODS"
    );
    assert!(
        is_subset_of_three_sorted(
            ROUTER_METHODS,
            RETIRED_GATED_METHODS,
            RETIRED_EXEMPT_METHODS,
            RETIRED_UNGATED_METHODS,
        ),
        "retired_gate.rs: every catalog::ROUTER_METHODS entry must be classified in RETIRED_GATED_METHODS, RETIRED_EXEMPT_METHODS, or RETIRED_UNGATED_METHODS"
    );
    assert!(
        is_subset_sorted(RETIRED_GATED_METHODS, ROUTER_METHODS)
            && is_subset_sorted(RETIRED_EXEMPT_METHODS, ROUTER_METHODS)
            && is_subset_sorted(RETIRED_UNGATED_METHODS, ROUTER_METHODS),
        "retired_gate.rs: RETIRED_GATED_METHODS / RETIRED_EXEMPT_METHODS / RETIRED_UNGATED_METHODS contains a stale method not in catalog::ROUTER_METHODS"
    );
};

/// Refuse `method` when it is a gated mutation scoped to a retired
/// workspace. Lookup failures fail open: the handler's own lookup reports
/// missing workspaces and agents with its usual error.
pub(crate) async fn check(
    api: &dyn WorkspaceApi,
    method: &str,
    params: &Map<String, Value>,
) -> Result<(), Error> {
    let method = crate::catalog::canonical_method(method);
    if !RETIRED_GATED_METHODS.contains(&method) {
        return Ok(());
    }
    let workspace_id = params
        .get("workspaceId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(WorkspaceId::from);
    let agent_id = params
        .get("agentId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(|s| AgentId::from(s.to_string()));
    if workspace_id.is_none() && agent_id.is_none() {
        return Ok(());
    }
    match api.retired_workspace_for(workspace_id, agent_id).await {
        Ok(Some(retired)) => Err(Error::WorkspaceRetired {
            workspace_id: retired.as_str().to_string(),
        }),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    /// Every router method is classified in exactly one list.
    #[test]
    fn every_router_method_is_classified_once() {
        let mut seen = HashSet::new();
        for m in RETIRED_GATED_METHODS
            .iter()
            .chain(RETIRED_EXEMPT_METHODS)
            .chain(RETIRED_UNGATED_METHODS)
        {
            assert!(seen.insert(*m), "{m} is classified more than once");
        }
        let router: HashSet<&str> = crate::catalog::ROUTER_METHODS.iter().copied().collect();
        let unclassified: Vec<_> = router.difference(&seen).collect();
        assert!(
            unclassified.is_empty(),
            "classify these router methods in retired_gate.rs (gated write, exempt, or ungated read/global): {unclassified:?}"
        );
        let stale: Vec<_> = seen.difference(&router).collect();
        assert!(stale.is_empty(), "not router methods: {stale:?}");
    }

    struct RetiredApi;

    impl WorkspaceApi for RetiredApi {
        fn retired_workspace_for(
            &self,
            workspace_id: Option<WorkspaceId>,
            agent_id: Option<AgentId>,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<Option<WorkspaceId>>> {
            Box::pin(async move {
                if workspace_id
                    .as_ref()
                    .is_some_and(|w| w.as_str() == "ws-retired")
                    || agent_id.as_ref().is_some_and(|a| a.0 == "agent-retired")
                {
                    return Ok(Some(WorkspaceId::from("ws-retired")));
                }
                Ok(None)
            })
        }
    }

    fn params(v: &Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[tokio::test]
    async fn gated_writes_are_refused_on_retired_workspaces_only() {
        let retired = params(&serde_json::json!({ "workspaceId": "ws-retired" }));
        let live = params(&serde_json::json!({ "workspaceId": "ws-live" }));
        for method in [
            "discussion.delete",
            "discussion.rename",
            "note.create",
            "task.update",
            "workspace.update",
            "file.write",
            "git.agentCommit",
            "script.start",
            "script.run",
            "terminal.create",
        ] {
            let err = check(&RetiredApi, method, &retired).await.unwrap_err();
            assert!(
                matches!(&err, Error::WorkspaceRetired { workspace_id } if workspace_id == "ws-retired"),
                "{method}: {err:?}"
            );
            check(&RetiredApi, method, &live).await.expect(method);
        }
        // Agent-scoped writes resolve the agent's workspace.
        let by_agent = params(&serde_json::json!({ "agentId": "agent-retired" }));
        assert!(check(&RetiredApi, "agent.rename", &by_agent).await.is_err());
        // Reads and the documented exceptions pass.
        for method in [
            "note.get",
            "workspace.get",
            "agent.getConversation",
            "workspace.delete",
            "workspace.unarchive",
            "workspace.markSeen",
            "agent.markSeen",
            "agent.sendMessage",
        ] {
            check(&RetiredApi, method, &retired).await.expect(method);
            check(&RetiredApi, method, &by_agent).await.expect(method);
        }
    }
}
