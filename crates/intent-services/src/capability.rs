//! Capability matrix and membership enforcement (multiplayer w3).
//!
//! Every front door — the wire router, the agent-facing `ws.*` bindings and
//! the hook runner — converges on the [`WorkspaceApi`](intent_core::WorkspaceApi)
//! implementation, so the matrix is enforced here, keyed on the
//! [`Caller`] bound to the request:
//!
//! - `Caller::Wire` binds the principal and its admitted `HostRole`.
//!   Workspace access rechecks durable authority: host members inherit
//!   ordinary workspaces; guests remain scoped to direct workspace grants.
//!   Only the primary host owner administers the daemon.
//! - `Caller::Agent` / `Caller::Daemon` — act with the owner's capabilities
//!   (decided: an agent steered by a collaborator still runs `ws.host.exec`).
//! - An unbound request (`current_caller() == None`) is **refused**
//!   (`Forbidden`, the w3 brief AC) by every protected gate and every
//!   membership-narrowing read. `Caller` is a `tokio::task_local!`, so every
//!   `tokio::spawn` drops the binding: daemon-internal work that reaches a
//!   gate (event fan-out, git status refresher, PR-monitor flush, the
//!   scheduled-delete timer, export finalisers, startup) binds
//!   `Caller::Daemon` explicitly, and the wire subscription snapshot / delta
//!   readers re-bind the *subscriber's* caller so a collaborator's channel
//!   never receives rows outside its membership. An unbound refusal also
//!   logs one `tracing::warn!` per gate, and under the
//!   [`ASSERT_BOUND_CALLER_ENV`] test seam (armed for every daemon the
//!   intentd integration suite spawns) it aborts the process, so a missed
//!   binding — even on a detached task nothing awaits — fails the e2e suite
//!   instead of degrading a background path silently.
//!
//! Workspace reads use [`Services::require_member`]; workspace CRUD uses
//! [`Services::require_workspace_manager`] and host-wide creation uses
//! [`Services::require_workspace_creator`]. [`Services::require_owner`]
//! remains the explicit-owner gate for guest sharing. Tooling and permission
//! prompts use effective workspace management. Host administration remains
//! separate via [`Services::require_administrator`].
//! A non-member is answered `NotFound` (membership is not disclosed); a
//! member lacking the capability gets [`Error::Forbidden`] (`-32003`, the
//! same code as the transport's default-deny allowlist).
//!
//! Cost: mutable host membership is rechecked once per gate, not per list
//! row. Workspace summaries project durable grants in one bounded SQL query.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

use intent_core::{
    current_caller, lift_from_principal_id, AgentId, Caller, Error, HostRole, PrincipalId, Result,
    Workspace, WorkspaceId, WorkspaceRole,
};
use intent_store::{ArchivedGuestSweep, CollaboratorAddOutcome};
use serde_json::{json, Value};

use crate::Services;

#[cfg(test)]
mod host_role_tests;

/// The log line an unbound gate evaluation emits (once per gate per process).
pub const UNBOUND_GATE_LOG: &str = "capability gate evaluated without a bound Caller; refusing";

/// Test seam (same shape as `INTENTD_ASSERT_HERMETIC_ROOT`): when set, an
/// unbound gate evaluation aborts the process instead of merely refusing,
/// so a missed spawn binding fails the e2e suite loudly rather than
/// degrading a background path into a swallowed `Forbidden`. An abort, not
/// a panic: a panic only unwinds the evaluating Tokio task, so a miss on a
/// detached task (a dropped `JoinHandle`) would leave the daemon running
/// and the test green. The integration-test `common` module sets it for
/// every daemon it spawns; production binaries never see it.
pub const ASSERT_BOUND_CALLER_ENV: &str = "INTENTD_ASSERT_BOUND_CALLER";

/// `data.detail` of a Member's repository-creation refusal.
pub(crate) const REPO_CREATE_OWNER_ONLY: &str = "repo-create-owner-only";

/// The bound collaborator principal, or `None` when the caller is not
/// constrained by the matrix (administrator, agent, daemon). An unbound
/// request is refused: `Forbidden`, logged once per `gate` per process so a
/// missed spawn binding shows up in the daemon log — and, under
/// [`ASSERT_BOUND_CALLER_ENV`], fatal to the process.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn gated_collaborator_caller(gate: &str) -> Result<Option<PrincipalId>> {
    match current_caller() {
        Some(Caller::Wire {
            principal_id,
            host_role: intent_core::HostRole::Member | intent_core::HostRole::Guest,
        }) => Ok(Some(principal_id)),
        Some(Caller::Wire { .. } | Caller::Agent { .. } | Caller::Daemon) => Ok(None),
        // Never ungated: an executor credential has no method authority.
        Some(Caller::Executor { .. } | Caller::App(_)) => {
            Err(crate::principal_ops::executor_forbidden())
        }
        None => {
            static WARNED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
            let first = WARNED
                .get_or_init(Mutex::default)
                .lock()
                .is_ok_and(|mut seen| seen.insert(gate.to_string()));
            if first {
                tracing::warn!(gate, "{UNBOUND_GATE_LOG}");
            }
            if std::env::var_os(ASSERT_BOUND_CALLER_ENV).is_some() {
                // stderr, not tracing: the abort below never flushes a
                // non-blocking log writer.
                eprintln!(
                    "{ASSERT_BOUND_CALLER_ENV}: capability gate `{gate}` evaluated without a \
                     bound Caller — bind the entry point (`with_caller` / `spawn_daemon`); \
                     aborting"
                );
                std::process::abort();
            }
            Err(Error::Forbidden(format!("{gate}: no caller is bound")))
        }
    }
}

/// [`gated_collaborator_caller`] for the membership-narrowing reads that
/// have no `what` of their own.
pub(crate) fn collaborator_caller() -> Result<Option<PrincipalId>> {
    gated_collaborator_caller("member")
}

fn not_a_member(workspace_id: &WorkspaceId) -> Error {
    Error::NotFound(format!("workspace {workspace_id}"))
}

/// The owner tag a search registers its cancel token under: the collaborator
/// principal, or `None` for an unconstrained caller. `search.cancel` from a
/// collaborator flips only tokens registered under its own tag; an
/// unconstrained caller cancels any (`CancelRegistry::cancel_as`). An
/// unbound caller is refused like every other gate.
pub(crate) fn search_owner() -> Result<Option<String>> {
    Ok(collaborator_caller()?.map(|principal_id| principal_id.0))
}

/// The `workspace.update` fields a member (collaborator) may set: the
/// workspace-card metadata the catalog promises. Every other field is
/// owner-only. `changes` is the serialised (camelCase) `WorkspaceUpdate`
/// delta, so a field is "touched" iff its key is present.
pub(crate) fn collaborator_editable_update(changes: &Value) -> bool {
    const EDITABLE: [&str; 5] = [
        "title",
        "tags",
        "statusMessage",
        "statusImageAssetId",
        "workDone",
    ];
    match changes.as_object() {
        Some(fields) => fields.keys().all(|k| EDITABLE.contains(&k.as_str())),
        None => false,
    }
}

/// The `agent.update` fields a member (collaborator) may set: the display
/// metadata the catalog promises (name, background flag). Every other field
/// — lifecycle (`status` / `isActive`), session ids, model / provider /
/// system prompt, task linkage, completion report, delegation depth, initial
/// message and attachment / context state — is owner-only.
pub(crate) fn collaborator_editable_agent_update(changes: &Value) -> bool {
    const EDITABLE: [&str; 3] = ["name", "nameExplicitlySet", "isBackground"];
    match changes.as_object() {
        Some(fields) => fields.keys().all(|k| EDITABLE.contains(&k.as_str())),
        None => false,
    }
}

impl Services {
    /// The collaborator caller's role in `workspace_id`; `Ok(None)` when the
    /// caller is not constrained by the matrix.
    async fn collaborator_role(
        &self,
        workspace_id: &WorkspaceId,
        gate: &str,
    ) -> Result<Option<(PrincipalId, Option<WorkspaceRole>)>> {
        let Some(principal_id) = gated_collaborator_caller(gate)? else {
            return Ok(None);
        };
        let role = self
            .store
            .get_workspace_member_role(workspace_id, &principal_id)
            .await?;
        Ok(Some((principal_id, role)))
    }

    /// Member+ gate for a workspace-scoped read / steer / edit. A
    /// collaborator who is not a member gets `NotFound`.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn require_member(&self, workspace_id: &WorkspaceId) -> Result<()> {
        if let Some(principal_id) = gated_collaborator_caller("member")? {
            match self.store.get_host_role(&principal_id).await {
                Ok(HostRole::Owner) => return Ok(()),
                Ok(HostRole::Member) => {
                    return if workspace_id.is_chief() {
                        Err(not_a_member(workspace_id))
                    } else {
                        self.store.get_workspace(workspace_id).await.map(|_| ())
                    }
                }
                Err(Error::NotFound(_)) => return Err(not_a_member(workspace_id)),
                Err(e) => return Err(e),
                _ => {}
            }
        }
        match self.collaborator_role(workspace_id, "member").await? {
            None | Some((_, Some(_))) => Ok(()),
            Some((_, None)) => Err(not_a_member(workspace_id)),
        }
    }

    /// Guest preview tunnel (`guestServicePreview: 1`): `principal_id` is a
    /// current member of `workspace_id`, read from the durable membership
    /// row on every call (a role cached at admission is never a grant).
    /// The chief workspace has no guests.
    pub(crate) async fn guest_preview_member(
        &self,
        principal_id: &PrincipalId,
        workspace_id: &WorkspaceId,
    ) -> Result<()> {
        if workspace_id.is_chief() {
            return Err(Error::Forbidden("not a member of this workspace".into()));
        }
        match self
            .store
            .get_workspace_member_role(workspace_id, principal_id)
            .await?
        {
            Some(_) => Ok(()),
            None => Err(Error::Forbidden("not a member of this workspace".into())),
        }
    }

    /// Guest browser tabs (`guestBrowserTabs: 1`): the current caller's
    /// principal when it is a workspace guest by its current host role, read
    /// from the store on every call; `None` for every other caller (owner,
    /// host member, agent, daemon). An unknown principal is refused.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn browser_guest_caller(&self) -> Result<Option<PrincipalId>> {
        let Some(Caller::Wire {
            principal_id,
            host_role: HostRole::Member | HostRole::Guest,
        }) = current_caller()
        else {
            return Ok(None);
        };
        match self.store.get_host_role(&principal_id).await {
            Ok(HostRole::Guest) => Ok(Some(principal_id)),
            Ok(_) => Ok(None),
            Err(Error::NotFound(_)) => Err(Error::Forbidden("browser: unknown principal".into())),
            Err(e) => Err(e),
        }
    }

    /// Guest browser tabs (`guestBrowserTabs: 1`): `principal_id` is a
    /// current member of `workspace_id` and the workspace is live (not
    /// archived, retired or deleted). Both are read on every call, so
    /// removal or archive revokes at once. A refusal is `NotFound`, which
    /// does not reveal whether the workspace exists.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn require_guest_browser_member(
        &self,
        principal_id: &PrincipalId,
        workspace_id: &WorkspaceId,
    ) -> Result<()> {
        if workspace_id.is_chief()
            || self
                .store
                .get_workspace_member_role(workspace_id, principal_id)
                .await?
                .is_none()
        {
            return Err(not_a_member(workspace_id));
        }
        let workspace = self.store.get_workspace(workspace_id).await?;
        if workspace.archived
            || workspace.is_retired()
            || workspace.status == intent_core::WorkspaceStatus::Deleted
        {
            return Err(not_a_member(workspace_id));
        }
        Ok(())
    }

    /// Guest browser tabs (`guestBrowserTabs: 1`): whether a guest may send
    /// another client's tab in `workspace_id` to `url`, and the URL to
    /// dispatch. Only `http` / `https` qualify. Private and local addresses
    /// ([`navigation_host_class`]) are refused, so a guest cannot point the
    /// host's browser into its network; any other non-loopback host is
    /// allowed as given.
    ///
    /// Loopback is the daemon's only when the owner's app rewrites it there,
    /// and the app rewrites exactly `daemon.localhost`, `localhost`,
    /// `127.0.0.1` and `[::1]`; any other spelling (`client.localhost`,
    /// `foo.localhost`, `127.0.0.2`, `0x7f.1`, `::ffff:127.0.0.1`, a trailing
    /// dot, userinfo) would load on the host's own machine, so it is refused.
    /// An allowed spelling must name a port a running service script of the
    /// workspace serves to guests (the guest preview rule: membership, live
    /// workspace, socket owned by the service tree, daemon-bridge services
    /// excluded), and the URL is returned with its host replaced by
    /// `daemon.localhost`, so the routed navigation always targets the
    /// daemon. Refusals are `Forbidden` (`-32003`).
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn require_guest_navigation_url(
        &self,
        principal_id: &PrincipalId,
        workspace_id: &WorkspaceId,
        url: &str,
    ) -> Result<String> {
        let refuse = |why: &str| {
            Err(Error::Forbidden(format!(
                "browser.navigateTab: a guest may send a shared tab only to an http(s) page or a \
                 port a service of this workspace serves; {why}"
            )))
        };
        let Ok(mut parsed) = url::Url::parse(url) else {
            return refuse("the URL does not parse");
        };
        if !matches!(parsed.scheme(), "http" | "https") {
            return refuse(&format!("{}: URLs are not allowed", parsed.scheme()));
        }
        match parsed.host().as_ref().map(navigation_host_class) {
            None => return refuse("the URL has no host"),
            Some(NavigationHost::Public) => return Ok(url.to_string()),
            Some(NavigationHost::Private(what)) => {
                return refuse(&format!("{what} addresses are not allowed"))
            }
            Some(NavigationHost::Loopback) => {}
        }
        if !is_daemon_loopback_spelling(url, &parsed) {
            return refuse(
                "a loopback URL must use daemon.localhost, localhost, 127.0.0.1 or [::1]",
            );
        }
        let Some(port) = parsed.port_or_known_default() else {
            return refuse("the loopback URL has no port");
        };
        if !intent_core::WorkspaceApi::guest_preview_port_allowed(
            self,
            principal_id.clone(),
            workspace_id.clone(),
            port,
        )
        .await?
        {
            return refuse(&format!(
                "port {port} is not served by a service of this workspace"
            ));
        }
        if parsed.set_host(Some(DAEMON_LOOPBACK_HOST)).is_err() {
            return refuse("the URL cannot target the daemon");
        }
        Ok(parsed.into())
    }

    /// Host owner/member capability for creating an ordinary workspace,
    /// including on an empty host. Re-read durable membership on every call:
    /// a connection's admitted role cannot survive removal as a cached grant.
    pub(crate) async fn require_workspace_creator(&self, what: &str) -> Result<()> {
        self.require_host_execution(what).await
    }

    /// Shared host execution and safe host reads. The current durable role,
    /// not a repository identity or the role cached at admission, grants it.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn require_host_execution(&self, what: &str) -> Result<()> {
        let Some(principal_id) = gated_collaborator_caller(what)? else {
            return Ok(());
        };
        match self.store.get_host_role(&principal_id).await? {
            HostRole::Owner | HostRole::Member => Ok(()),
            HostRole::Guest => Err(Error::Forbidden(format!("{what} requires host membership"))),
        }
    }

    /// Workspace management is independent of daemon administration. Keep
    /// the existing explicit workspace-owner path; inherited host membership
    /// applies only to ordinary workspaces and overrides retained guest rows.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn require_workspace_manager(
        &self,
        workspace_id: &WorkspaceId,
        what: &str,
    ) -> Result<()> {
        if let Some(principal_id) = gated_collaborator_caller(what)? {
            match self.store.get_host_role(&principal_id).await {
                Ok(HostRole::Owner) => return Ok(()),
                Ok(HostRole::Member) => {
                    return if workspace_id.is_chief() {
                        Err(not_a_member(workspace_id))
                    } else {
                        Ok(())
                    }
                }
                Err(Error::NotFound(_)) => return Err(not_a_member(workspace_id)),
                Err(e) => return Err(e),
                _ => {}
            }
        }
        self.require_owner(workspace_id, what).await
    }

    /// Scoped authority for agent creation and operating saved scripts. Never
    /// use for terminal access, arbitrary execution, sharing or workspace CRUD.
    /// Returns whether this is a restricted Manager guest (for field checks).
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn require_workspace_operator(
        &self,
        workspace_id: &WorkspaceId,
        what: &str,
    ) -> Result<bool> {
        if let Some(principal_id) = gated_collaborator_caller(what)? {
            if self.store.get_host_role(&principal_id).await? == HostRole::Guest {
                match self
                    .store
                    .get_workspace_member_role(workspace_id, &principal_id)
                    .await?
                {
                    Some(WorkspaceRole::Manager) => return Ok(true),
                    Some(WorkspaceRole::Collaborator) => {
                        return Err(Error::Forbidden(format!(
                            "{what} requires a workspace Manager"
                        )))
                    }
                    None => return Err(not_a_member(workspace_id)),
                    Some(WorkspaceRole::Owner) => {}
                }
            }
        }
        self.require_workspace_manager(workspace_id, what).await?;
        Ok(false)
    }

    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn require_saved_script_operator(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        what: &str,
    ) -> Result<()> {
        if self.require_workspace_operator(workspace_id, what).await? {
            let script = self
                .store
                .get_script_in_workspace(workspace_id, script_id)
                .await?
                .ok_or_else(|| Error::NotFound("script".into()))?;
            if script.purpose != intent_core::ScriptPurpose::Saved {
                return Err(Error::Forbidden(format!("{what} requires a saved script")));
            }
        }
        Ok(())
    }

    pub(crate) async fn workspace_members_set_role_op(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        role: WorkspaceRole,
    ) -> Result<Value> {
        self.require_owner(workspace_id, "workspace.members.setRole")
            .await?;
        self.store.get_workspace(workspace_id).await?;
        let actor = gated_collaborator_caller("workspace.members.setRole")?;
        let changed = self
            .store
            .set_workspace_guest_role(workspace_id, principal_id, role, actor.as_ref())
            .await?;
        if changed {
            crate::publish_event(
                self.event_bus.as_ref(),
                crate::workspace_updated_event(
                    workspace_id,
                    &json!({"members":true,"rolePrincipalId":principal_id,"role":role}),
                ),
            )
            .await;
        }
        Ok(
            json!({"workspaceId":workspace_id,"principalId":principal_id,"role":role,"changed":changed}),
        )
    }

    /// Owner-only gate. A collaborator member gets `Forbidden`; a non-member
    /// `NotFound`.
    pub(crate) async fn require_owner(&self, workspace_id: &WorkspaceId, what: &str) -> Result<()> {
        match self.collaborator_role(workspace_id, what).await? {
            None | Some((_, Some(WorkspaceRole::Owner))) => Ok(()),
            Some((_, Some(WorkspaceRole::Collaborator | WorkspaceRole::Manager))) => Err(
                Error::Forbidden(format!("{what} requires the workspace owner")),
            ),
            Some((_, None)) => Err(not_a_member(workspace_id)),
        }
    }

    /// Repository creation (§5.27 "Creating repositories", §5.53 "Creating a
    /// project") acts with the host owner's forge credential: a host Member,
    /// an agent, or any other per-principal caller is `-32003`
    /// `{ code: "forbidden", detail: "repo-create-owner-only" }`.
    pub(crate) fn require_repo_create_owner(what: &str) -> Result<()> {
        // Agents act for whoever runs them, never as the owner's own hand:
        // creating a repository is a user action.
        if matches!(current_caller(), Some(Caller::Agent { .. })) {
            return Err(Error::Forbidden(REPO_CREATE_OWNER_ONLY.into()));
        }
        match gated_collaborator_caller(what)? {
            None => Ok(()),
            Some(_) => Err(Error::Forbidden(REPO_CREATE_OWNER_ONLY.into())),
        }
    }

    /// Administrator-only gate: a per-principal (collaborator) wire caller is
    /// refused regardless of workspace roles.
    pub(crate) fn require_administrator(what: &str) -> Result<()> {
        match gated_collaborator_caller(what)? {
            None => Ok(()),
            Some(_) => Err(Error::Forbidden(format!(
                "{what} requires the daemon administrator"
            ))),
        }
    }

    /// The agent's workspace for a membership check: the metadata-only
    /// session row (no transcript hydration — monorepo#958); an unknown
    /// agent is `NotFound`.
    pub(crate) async fn agent_workspace(&self, agent_id: &AgentId) -> Result<WorkspaceId> {
        Ok(self
            .store
            .get_agent_session_summary(agent_id)
            .await?
            .workspace_id
            .clone())
    }

    /// Member+ gate keyed by agent: resolves the agent's workspace (one point
    /// read, collaborator callers only) and requires membership there. An
    /// unknown agent is `NotFound` either way.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn require_agent_member(&self, agent_id: &AgentId) -> Result<()> {
        if gated_collaborator_caller("member")?.is_none() {
            return Ok(());
        }
        let workspace_id = self.agent_workspace(agent_id).await?;
        self.require_member(&workspace_id).await
    }

    /// [`Self::require_agent_member`] for a call that also names the
    /// workspace the turn runs against (`agent.sendMessage`,
    /// `agent.sendQueuedMessageNow`, `agent.editAndRegenerate`): a
    /// collaborator's caller-supplied `workspace_id` must be the agent's own
    /// workspace, otherwise the agent is `NotFound` there — the turn's side
    /// effects (archived check, `try_begin`, events, spawn cwd) are keyed by
    /// that id, so a member of A must not run A's agent "in" workspace B.
    pub(crate) async fn require_agent_member_in(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
    ) -> Result<()> {
        if gated_collaborator_caller("member")?.is_none() {
            return Ok(());
        }
        let agent_workspace = self.agent_workspace(agent_id).await?;
        if agent_workspace != *workspace_id {
            return Err(Error::NotFound(format!("agent {agent_id}")));
        }
        self.require_member(&agent_workspace).await
    }

    /// Effective management keyed by agent, including another person's agent.
    /// Resolve the workspace too: an orphaned session cannot expose a prompt.
    pub(crate) async fn require_agent_owner(&self, agent_id: &AgentId, what: &str) -> Result<()> {
        if gated_collaborator_caller(what)?.is_none() {
            return Ok(());
        }
        let workspace_id = self.agent_workspace(agent_id).await?;
        self.require_workspace_manager(&workspace_id, what).await?;
        self.store.get_workspace(&workspace_id).await.map(|_| ())
    }

    /// PTY ids are host-global. Resolve their workspace before admitting a
    /// member; an ACP session-scoped PTY is not a workspace terminal.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub async fn require_terminal_manager(&self, terminal_id: &str, what: &str) -> Result<()> {
        if gated_collaborator_caller(what)?.is_none() {
            return Ok(());
        }
        let info = intent_pty::PtyId::parse(terminal_id)
            .and_then(|id| self.pty.info(id))
            .ok_or_else(|| Error::NotFound(format!("terminal {terminal_id}")))?;
        let workspace_id = WorkspaceId::from(info.scope.as_str());
        self.require_workspace_manager(&workspace_id, what).await?;
        self.store.get_workspace(&workspace_id).await.map(|_| ())
    }

    /// Path-based `git.*` gate (`git.getBranches` / `branchStatus` / `pull` /
    /// `getRemoteUrl` take a caller-supplied `repoPath`): a collaborator may
    /// only name a path that is the worktree, repository path or a registered
    /// git root of one of its member workspaces; anything else is `Forbidden`
    /// before the path is even validated (no existence disclosure). The
    /// pre-registration workspace-create flow keeps arbitrary paths for the
    /// administrator / agent / daemon callers.
    pub(crate) async fn require_member_repo_path(&self, repo_path: &str, what: &str) -> Result<()> {
        if let Some(principal) = gated_collaborator_caller(what)? {
            if matches!(
                self.store.get_host_role(&principal).await?,
                HostRole::Owner | HostRole::Member
            ) {
                // Creation/discovery can precede workspace registration. The
                // host's repository connections still supply execution.
                return Ok(());
            }
        }
        let Some(visible) = self.visible_workspace_ids().await? else {
            return Ok(());
        };
        let forbidden = || {
            Error::Forbidden(format!(
                "{what}: repoPath is not a member workspace checkout"
            ))
        };
        let wanted = std::path::Path::new(repo_path);
        let wanted = intent_core::canonicalize(wanted).unwrap_or_else(|_| wanted.to_path_buf());
        for workspace_id in &visible {
            let Ok(ws) = self.store.get_workspace(workspace_id).await else {
                continue;
            };
            let mut candidates: Vec<String> =
                [ws.worktree_path.as_deref(), ws.repository_path.as_deref()]
                    .into_iter()
                    .flatten()
                    .filter(|p| !p.is_empty())
                    .map(str::to_string)
                    .collect();
            if let Some(repo_id) = ws.repo_id.as_deref().filter(|id| !id.is_empty()) {
                candidates.push(
                    intent_git::node_git::cloud_repo_path(repo_id)
                        .to_string_lossy()
                        .into_owned(),
                );
            }
            candidates.extend(
                self.store
                    .list_workspace_git_roots(workspace_id)
                    .await?
                    .into_iter()
                    .map(|root| root.path),
            );
            for candidate in candidates {
                let candidate = std::path::Path::new(&candidate);
                let candidate = intent_core::canonicalize(candidate)
                    .unwrap_or_else(|_| candidate.to_path_buf());
                if candidate == wanted {
                    return Ok(());
                }
            }
        }
        Err(forbidden())
    }

    /// The workspace ids a collaborator caller may see, or `None` when the
    /// caller is unconstrained. One query, independent of the list length.
    pub(crate) async fn visible_workspace_ids(&self) -> Result<Option<HashSet<WorkspaceId>>> {
        let Some(principal_id) = collaborator_caller()? else {
            return Ok(None);
        };
        match self.store.get_host_role(&principal_id).await? {
            HostRole::Owner => return Ok(None),
            HostRole::Member => {
                return Ok(Some(
                    self.store
                        .ordinary_workspace_ids()
                        .await?
                        .into_iter()
                        .collect(),
                ))
            }
            HostRole::Guest => {}
        }
        Ok(Some(
            self.store
                .list_principal_memberships(&principal_id)
                .await?
                .into_iter()
                .map(|m| m.workspace_id)
                .collect(),
        ))
    }

    /// The workspace ids a caller may manage, or `None` when unconstrained.
    /// Guests retain their old explicit-owner boundary.
    pub(crate) async fn owned_workspace_ids(&self) -> Result<Option<HashSet<WorkspaceId>>> {
        let Some(principal_id) = collaborator_caller()? else {
            return Ok(None);
        };
        match self.store.get_host_role(&principal_id).await? {
            HostRole::Owner => return Ok(None),
            HostRole::Member => {
                return Ok(Some(
                    self.store
                        .ordinary_workspace_ids()
                        .await?
                        .into_iter()
                        .collect(),
                ))
            }
            HostRole::Guest => {}
        }
        Ok(Some(
            self.store
                .list_principal_memberships(&principal_id)
                .await?
                .into_iter()
                .filter(|m| m.role == WorkspaceRole::Owner)
                .map(|m| m.workspace_id)
                .collect(),
        ))
    }

    /// `agent.pendingPermissions` (unfiltered) for a collaborator: keep only
    /// the prompts of agents in workspaces the caller may manage. One
    /// metadata-only session read per distinct prompting agent (pending
    /// prompts are few); an agent that no longer resolves is dropped.
    pub(crate) async fn retain_owned_agent_prompts(
        &self,
        requests: &mut Vec<intent_acp::PermissionRequestData>,
    ) -> Result<()> {
        let Some(owned) = self.owned_workspace_ids().await? else {
            return Ok(());
        };
        let mut by_agent: HashMap<String, bool> = HashMap::new();
        for request in requests.iter() {
            if by_agent.contains_key(&request.session_id) {
                continue;
            }
            let allowed = match self
                .agent_workspace(&AgentId::from(request.session_id.as_str()))
                .await
            {
                Ok(workspace_id) => owned.contains(&workspace_id),
                Err(Error::NotFound(_)) => false,
                Err(e) => return Err(e),
            };
            by_agent.insert(request.session_id.clone(), allowed);
        }
        requests.retain(|r| by_agent.get(&r.session_id).copied().unwrap_or(false));
        Ok(())
    }

    /// Membership filter for `workspace.list` rows (and the workspace channel
    /// snapshot): a collaborator keeps only the workspaces it is a member of.
    pub(crate) async fn retain_member_workspaces(&self, list: &mut Vec<Workspace>) -> Result<()> {
        if let Some(visible) = self.visible_workspace_ids().await? {
            list.retain(|ws| visible.contains(&ws.id));
        }
        Ok(())
    }

    /// `workspace.members.list`: see
    /// [`intent_core::WorkspaceApi::workspace_members_list`].
    ///
    /// A list by the primary user (the owner's wire caller, or an agent /
    /// the daemon acting for it) whose cached primary row has no GitHub
    /// login yet spawns the same rate-limited, detached identity refresh
    /// `principal.me` does (intent-hq/intent#5534): the rows already
    /// loaded are served as-is, and the next list carries the attached
    /// identity. No extra store read — the primary row comes from the
    /// principal snapshot the rows are enriched from.
    pub(crate) async fn workspace_members_list_op(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Value> {
        self.require_member(workspace_id).await?;
        self.store.get_workspace(workspace_id).await?;
        let members = self
            .store
            .list_effective_workspace_members(workspace_id)
            .await?;
        let guests = self.store.count_workspace_guests(workspace_id).await?;
        if let Some(primary) = members.iter().map(|m| &m.principal).find(|p| p.is_primary) {
            self.refresh_primary_identity_if_unlinked(primary).await;
        }
        let rows: Vec<Value> = members
            .iter()
            .map(|m| {
                let p = &m.principal;
                crate::principal_ops::with_principal_identity(
                    json!({
                        "principalId": p.id,
                        "login": p.login,
                        "displayName": p.display_name,
                        "avatarUrl": p.avatar_url,
                        "role": m.role,
                        "hostRole": m.host_role,
                        "addedAt": m.added_at,
                    }),
                    p,
                )
            })
            .collect();
        Ok(json!({
            "members": rows,
            "guestCount": guests.committed(),
            "guestLimit": self.max_guests_per_workspace(),
        }))
    }

    /// `workspace.members.remove`: see
    /// [`intent_core::WorkspaceApi::workspace_members_remove`]. Owner/member.
    /// Active host members require host-membership removal; retained grants
    /// survive the typed refusal under the store's write lock.
    /// Removing the owner is `InvalidParams`; removing a non-member is a
    /// no-op (`removed: false`). On removal the member's queued user
    /// messages on the workspace's agents are dropped and a
    /// `workspace:updated { changes: { members: true, removedPrincipalId } }`
    /// event is published: the removed member's workspace-channel forwarder
    /// (which runs under that member's caller) maps it to a `removedIds`
    /// delta, and every later re-read of the workspace by that member is
    /// `NotFound`, so its workspace-scoped channels deliver nothing further.
    pub(crate) async fn workspace_members_remove_op(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
    ) -> Result<Value> {
        self.require_workspace_manager(workspace_id, "workspace.members.remove")
            .await?;
        self.store.get_workspace(workspace_id).await?;
        let removed = self
            .remove_collaborator_fenced(workspace_id, principal_id, "workspace.members.remove")
            .await?;
        Ok(json!({ "removed": removed }))
    }

    /// `workspace.members.add`: see
    /// [`intent_core::WorkspaceApi::workspace_members_add`]. Owner/member. The
    /// principal must be an active host member (a no-op) or a credentialed guest — it exists, is not the primary
    /// principal and holds at least one active credential, the same
    /// predicate `principal.list` rows satisfy — else `InvalidParams`. An
    /// existing member (either role) is answered `added: false` with nothing
    /// published; otherwise the guest cap is spent like an invite mint
    /// (collaborators plus open invites, `guest-limit` at the cap). The
    /// credential predicate, the cap check and the insert run in one store
    /// transaction, so concurrent adds cannot overshoot the last seat and a
    /// `principal.revokeSelf` that commits first can never leave a seated
    /// member without an active credential (it revokes credentials before
    /// it snapshots memberships, so an add that committed first is torn
    /// down by the revocation instead). On insert the `addedPrincipalId`
    /// `workspace:updated` is published, so the guest's open workspace
    /// channel (which re-reads under its own caller) upserts the now-visible
    /// workspace without a reconnect.
    pub(crate) async fn workspace_members_add_op(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
    ) -> Result<Value> {
        self.require_workspace_manager(workspace_id, "workspace.members.add")
            .await?;
        self.store.get_workspace(workspace_id).await?;
        let principal = match self.store.get_principal(principal_id).await {
            Ok(p) => p,
            Err(Error::NotFound(_)) => {
                return Err(Error::InvalidParams(format!(
                    "unknown principal {principal_id}"
                )));
            }
            Err(e) => return Err(e),
        };
        if principal.is_primary {
            return Err(Error::InvalidParams(format!(
                "principal {principal_id} is the primary principal and cannot be added as a guest"
            )));
        }
        let added = self.attach_collaborator(workspace_id, principal_id).await?;
        let member_count = self.member_count(workspace_id).await?;
        Ok(json!({ "added": added, "memberCount": member_count }))
    }

    /// Counterpart of [`Self::finish_collaborator_removal`] for a direct add: seat the
    /// `collaborator` under the guest cap in one store transaction
    /// ([`intent_store::Store::add_workspace_collaborator_within_cap`]) and,
    /// when a row was inserted, publish the `addedPrincipalId`
    /// `workspace:updated` an invite join publishes (`commit_invite_join`
    /// keeps its own copy: its insert is part of the invite-redemption
    /// transaction). Returns whether a row was inserted; a full workspace is
    /// `guest-limit`, a principal without an active credential (checked
    /// inside the same transaction) is `InvalidParams`, an archived
    /// workspace (same transaction) is `workspace-archived`.
    pub(crate) async fn attach_collaborator(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
    ) -> Result<bool> {
        // A tenant whose settings document is in the store (an orchestrator
        // tenant: its replicas included) reads the cap from it inside the
        // add's write; a daemon whose settings are its `config.toml` (one
        // process) reads its own snapshot.
        let outcome = if self.store.keeps_tenant_settings() {
            self.store
                .add_workspace_collaborator_reading_cap(
                    workspace_id,
                    principal_id,
                    &crate::settings_registry::stored_guest_cap,
                )
                .await?
        } else {
            self.store
                .add_workspace_collaborator_within_cap(
                    workspace_id,
                    principal_id,
                    self.members_add_guest_cap(),
                )
                .await?
        };
        let added = match outcome {
            CollaboratorAddOutcome::Added => true,
            CollaboratorAddOutcome::AlreadyMember => false,
            CollaboratorAddOutcome::NoActiveCredential => {
                return Err(Error::InvalidParams(format!(
                    "principal {principal_id} has no active credential on this host"
                )));
            }
            CollaboratorAddOutcome::WorkspaceFull => {
                return Err(Error::Invite(intent_core::InviteErrorKind::GuestLimit));
            }
            CollaboratorAddOutcome::WorkspaceArchived => {
                return Err(Error::Invite(
                    intent_core::InviteErrorKind::WorkspaceArchived,
                ));
            }
        };
        if added {
            let member_count = self.member_count(workspace_id).await?;
            crate::publish_event(
                self.event_bus.as_ref(),
                crate::workspace_updated_event(
                    workspace_id,
                    &json!({
                        "members": true,
                        "addedPrincipalId": principal_id,
                        "memberCount": member_count,
                    }),
                ),
            )
            .await;
        }
        Ok(added)
    }

    /// Commit a guest's removal from `workspace_id` and drop its queued
    /// instructions there, fenced like host removal
    /// (`host_members_remove_op`): the instruction authority's write side
    /// waits out every admission that already passed its member check, and
    /// the commit and the in-memory sweep run under the queue persist gate,
    /// so no admitted instruction is queued, and no stale snapshot is
    /// persisted, after the sweep. Returns whether a row was removed.
    pub(crate) async fn remove_collaborator_fenced(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        what: &str,
    ) -> Result<bool> {
        let _authority = self.workspace_removal_authority(what).await?;
        #[cfg(test)]
        self.member_removal_commit_pause.pause().await;
        let persist = self.agent_queue_persist_gate.lock().await;
        let removed = self
            .store
            .remove_workspace_guest(workspace_id, principal_id)
            .await?;
        let changed = if removed {
            self.drop_workspace_queues_from(workspace_id, std::slice::from_ref(principal_id))
                .await
        } else {
            Vec::new()
        };
        drop(persist);
        self.finish_collaborator_removal(workspace_id, principal_id, removed, changed)
            .await
    }

    /// Announce a committed removal: republish each queue `changed` by its
    /// sweep, then the `removedPrincipalId` delta.
    pub(crate) async fn finish_collaborator_removal(
        &self,
        workspace_id: &WorkspaceId,
        principal_id: &PrincipalId,
        removed: bool,
        changed: Vec<AgentId>,
    ) -> Result<bool> {
        for agent_id in changed {
            self.publish_queue_updated_for(&agent_id, workspace_id)
                .await;
        }
        if removed {
            let member_count = self.member_count(workspace_id).await?;
            crate::publish_event(
                self.event_bus.as_ref(),
                crate::workspace_updated_event(
                    workspace_id,
                    &json!({
                        "members": true,
                        "removedPrincipalId": principal_id,
                        "memberCount": member_count,
                    }),
                ),
            )
            .await;
        }
        Ok(removed)
    }

    /// `workspace.archive` guest teardown AFTER the atomic store sweep
    /// ([`Store::archive_workspace_detaching_guests`]) committed: for every
    /// detached collaborator drop its queued messages and publish the
    /// `members.remove` delta (`{ members, removedPrincipalId, memberCount }`,
    /// `memberCount` counting down to the committed survivor count), then
    /// ONE `{ invites: true }` `workspace:updated` when at least one invite
    /// was revoked (the `workspace.invite.revoke` delta). No store write
    /// happens here — the access change is already durable, this only
    /// announces it.
    pub(crate) async fn publish_archived_guest_deltas(
        &self,
        workspace_id: &WorkspaceId,
        sweep: &ArchivedGuestSweep,
    ) {
        let mut member_count = sweep
            .member_count
            .saturating_add(u64::try_from(sweep.removed_collaborators.len()).unwrap_or(0));
        let persist = self.agent_queue_persist_gate.lock().await;
        let changed = self
            .drop_workspace_queues_from(workspace_id, &sweep.removed_collaborators)
            .await;
        drop(persist);
        for agent_id in changed {
            self.publish_queue_updated_for(&agent_id, workspace_id)
                .await;
        }
        for principal_id in &sweep.removed_collaborators {
            member_count = member_count.saturating_sub(1);
            crate::publish_event(
                self.event_bus.as_ref(),
                crate::workspace_updated_event(
                    workspace_id,
                    &json!({
                        "members": true,
                        "removedPrincipalId": principal_id,
                        "memberCount": member_count,
                    }),
                ),
            )
            .await;
        }
        if sweep.revoked_invites > 0 {
            crate::publish_event(
                self.event_bus.as_ref(),
                crate::workspace_updated_event(workspace_id, &json!({ "invites": true })),
            )
            .await;
        }
    }

    /// The archive guest sweep's admission fence. The archive commit and
    /// first sweep run under the archive fence, where the instruction
    /// authority's write side cannot be taken: a queue drain holds a read
    /// admission while it waits for that fence to start a turn. So once the
    /// fence is released, wait out every admission that passed its member
    /// check before the commit and sweep again what those queued, for each
    /// detached guest who still has no access. A guest re-seated in between
    /// (unarchive, then `workspace.members.add`) keeps every queued
    /// instruction, including one admitted before the archive: it is a
    /// member again, so the drain backstop keeps it too.
    pub(crate) async fn sweep_archived_guests_after_admissions(
        &self,
        workspace_id: &WorkspaceId,
        removed: &[PrincipalId],
    ) {
        if removed.is_empty() {
            return;
        }
        let _authority = match self.workspace_removal_authority("workspace.archive").await {
            Ok(authority) => authority,
            Err(e) => {
                tracing::warn!(error = %e, workspace = %workspace_id, "workspace.archive: admission fence skipped; the drain backstop discards late instructions");
                return;
            }
        };
        let mut gone = Vec::new();
        for principal_id in removed {
            match self.lost_workspace_access(workspace_id, principal_id).await {
                Ok(true) => gone.push(principal_id.clone()),
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(error = %e, workspace = %workspace_id, "workspace.archive: access re-read failed; the drain backstop discards late instructions");
                }
            }
        }
        if gone.is_empty() {
            return;
        }
        let persist = self.agent_queue_persist_gate.lock().await;
        let changed = self.drop_workspace_queues_from(workspace_id, &gone).await;
        drop(persist);
        for agent_id in changed {
            self.publish_queue_updated_for(&agent_id, workspace_id)
                .await;
        }
    }

    /// Drop every queued entry stamped with one of `principals` on the
    /// agents of `workspace_id`; returns the agents whose queue changed.
    /// The caller holds `agent_queue_persist_gate` and republishes (which
    /// persists) each changed queue after releasing it. A failed agent
    /// listing keeps the entries for the drain backstop
    /// ([`Services::discard_revoked_instructions`]).
    async fn drop_workspace_queues_from(
        &self,
        workspace_id: &WorkspaceId,
        principals: &[PrincipalId],
    ) -> Vec<AgentId> {
        if principals.is_empty() {
            return Vec::new();
        }
        // Message-free: this runs under daemon-wide gates.
        let sessions = match self.store.list_agent_session_summaries(workspace_id).await {
            Ok(sessions) => sessions,
            Err(e) => {
                tracing::warn!(error = %e, workspace = %workspace_id, "members.remove: agent list failed; queued messages kept");
                return Vec::new();
            }
        };
        let mut changed = Vec::new();
        let mut guard = self
            .agent_queues
            .lock()
            .expect("agent queue registry poisoned");
        for session in &sessions {
            let Some(queue) = guard.get_mut(&session.id) else {
                continue;
            };
            let before = queue.len();
            queue.retain(|m| {
                lift_from_principal_id(m.message_metadata.as_ref())
                    .is_none_or(|author| !principals.contains(&author))
            });
            if queue.len() != before {
                changed.push(session.id.clone());
            }
        }
        changed
    }
}

#[cfg(test)]
mod removal_fence_tests;

#[cfg(test)]
mod direct_instruction_fence_tests;

#[cfg(test)]
mod sharing_tests;

#[cfg(test)]
mod tests {
    use super::*;
    pub(super) use crate::test_support::capability_fixtures::{fixture, Role};
    use crate::tests::{workspace, TempDb};
    use intent_core::{with_caller, WorkspaceApi};
    use intent_store::Store;

    const ROLES: [Role; 6] = [
        Role::Administrator,
        Role::Owner,
        Role::Collaborator,
        Role::NonMember,
        Role::Agent,
        Role::Daemon,
    ];

    /// Collapse a guarded call's outcome to the matrix cell it should land
    /// on: `ok`, `forbidden` (`-32003`) or `not-found` (membership hidden).
    fn cell<T>(r: &Result<T>) -> &'static str {
        match r {
            Ok(_) => "ok",
            Err(Error::Forbidden(_)) => "forbidden",
            Err(Error::NotFound(_)) => "not-found",
            Err(e) => panic!("unexpected error class: {e}"),
        }
    }

    /// An executor credential has no method authority: the collaborator
    /// gate refuses it instead of treating it as unconstrained, and so does
    /// a member-class guard behind it.
    #[tokio::test]
    async fn executor_callers_are_refused_not_ungated() {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        let executor = Caller::Executor {
            credential_id: intent_core::ExecutorCredentialId::new(),
            backend_id: "backend-1".into(),
        };
        let gate = with_caller(executor.clone(), async {
            gated_collaborator_caller("test")
        })
        .await;
        assert!(matches!(gate, Err(Error::Forbidden(_))), "{gate:?}");
        let guard = with_caller(executor.clone(), f.services.require_member(&f.ws)).await;
        assert_eq!(cell(&guard), "forbidden");
        let read = with_caller(executor, f.services.get_workspace(f.ws.clone())).await;
        assert_eq!(cell(&read), "forbidden");
    }

    /// Member+ (Read / Steer & edit): every member and every bound
    /// unconstrained caller passes; a non-member is `NotFound`.
    #[tokio::test]
    async fn member_class_by_role() {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        for role in ROLES {
            let expected = match role {
                Role::NonMember => "not-found",
                _ => "ok",
            };
            let guard = f.run(role, f.services.require_member(&f.ws)).await;
            assert_eq!(cell(&guard), expected, "require_member as {role:?}");
            let read = f.run(role, f.services.get_workspace(f.ws.clone())).await;
            assert_eq!(cell(&read), expected, "workspace.get as {role:?}");
            let roster = f
                .run(role, f.services.workspace_members_list(f.ws.clone()))
                .await;
            assert_eq!(
                cell(&roster),
                expected,
                "workspace.members.list as {role:?}"
            );
            let steer = f.run(role, f.services.mark_seen(f.ws.clone())).await;
            assert_eq!(cell(&steer), expected, "workspace.markSeen as {role:?}");
        }
        // A non-member's refusal is indistinguishable from a missing id.
        let missing = f
            .run(
                Role::NonMember,
                f.services.get_workspace(WorkspaceId::new()),
            )
            .await;
        assert_eq!(cell(&missing), "not-found");
    }

    #[tokio::test]
    async fn task_list_preserves_member_gate() {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        for role in ROLES {
            let result = f.run(role, f.services.task_list(f.ws.clone(), None)).await;
            let expected = if matches!(role, Role::NonMember) {
                "not-found"
            } else {
                "ok"
            };
            assert_eq!(cell(&result), expected, "task.list as {role:?}");
        }
        // Authorization precedes both status validation and the projected read.
        let denied = f
            .run(
                Role::NonMember,
                f.services.task_list(f.ws.clone(), Some("invalid".into())),
            )
            .await;
        assert_eq!(cell(&denied), "not-found");
    }

    /// Owner-only: the owner and every bound unconstrained caller pass; a
    /// collaborator member is `Forbidden`; a non-member stays `NotFound`.
    #[tokio::test]
    async fn owner_class_by_role() {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        // A credential for the collaborator so an add of it passes the
        // credentialed-guest check and lands on the idempotent branch.
        f.services
            .store
            .insert_principal_credential(&f.collaborator, &"c".repeat(64))
            .await
            .expect("collaborator credential");
        for role in ROLES {
            let expected = match role {
                Role::Collaborator => "forbidden",
                Role::NonMember => "not-found",
                _ => "ok",
            };
            let guard = f
                .run(role, f.services.require_owner(&f.ws, "workspace.delete"))
                .await;
            assert_eq!(cell(&guard), expected, "require_owner as {role:?}");
            // Removing a principal that is not a member is a no-op, so the
            // fixture survives every column.
            let remove = f
                .run(
                    role,
                    f.services
                        .workspace_members_remove(f.ws.clone(), f.outsider.clone()),
                )
                .await;
            assert_eq!(
                cell(&remove),
                expected,
                "workspace.members.remove as {role:?}"
            );
            // Adding the existing collaborator is the idempotent no-op, so
            // the fixture survives every column too.
            let add = f
                .run(
                    role,
                    f.services
                        .workspace_members_add(f.ws.clone(), f.collaborator.clone()),
                )
                .await;
            assert_eq!(cell(&add), expected, "workspace.members.add as {role:?}");
            if let Ok(v) = add {
                assert_eq!(v["added"], false, "{role:?}: {v}");
            }
        }
        let refused = f
            .run(
                Role::Collaborator,
                f.services.require_owner(&f.ws, "workspace.delete"),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.code(), -32003);
        assert!(
            refused.to_string().contains("workspace.delete"),
            "{refused}"
        );
    }

    /// `workspace.setHome` is the owner's and managers': a collaborator is
    /// `-32003` before anything else; an allowed caller on a daemon without
    /// workspace homes gets `homes-unsupported`.
    #[tokio::test]
    async fn set_home_by_role() {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        let to = serde_json::json!({ "to": { "kind": "machine", "nodeId": "n-1" } });
        for role in ROLES {
            let result = f
                .run(
                    role,
                    f.services.set_workspace_home_op(f.ws.clone(), to.clone()),
                )
                .await;
            match role {
                Role::Collaborator => {
                    let refused = result.unwrap_err();
                    assert_eq!(refused.code(), -32003, "{refused}");
                }
                Role::NonMember => assert_eq!(cell(&result), "not-found"),
                _ => {
                    let refused = result.unwrap_err();
                    assert_eq!(refused.code(), -32602, "{role:?}: {refused}");
                    let Error::RemoteMachine(failure) = refused else {
                        panic!("{role:?}: {refused}");
                    };
                    assert_eq!(failure.data["code"], "homes-unsupported", "{role:?}");
                }
            }
        }
    }

    /// Administrator-only: every per-principal (collaborator) wire caller is
    /// `Forbidden` regardless of workspace role; the administrator, agents
    /// and the daemon pass.
    #[tokio::test]
    async fn administrator_class_by_role() {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        for role in ROLES {
            let expected = match role {
                Role::Owner | Role::Collaborator | Role::NonMember => "forbidden",
                Role::Administrator | Role::Agent | Role::Daemon => "ok",
            };
            let guard = f
                .run(role, async { Services::require_administrator("git.clone") })
                .await;
            assert_eq!(cell(&guard), expected, "require_administrator as {role:?}");
            let roster = f.run(role, f.services.principal_list()).await;
            assert_eq!(cell(&roster), expected, "principal.list as {role:?}");
            // `host.exec` through the trait: a collaborator never reaches the
            // runner; an agent (steered by anyone) and the daemon do — the
            // empty args fail on params, past the guard.
            let exec = f
                .run(role, f.services.host_exec(f.ws.clone(), json!({})))
                .await;
            match expected {
                "forbidden" => assert!(
                    matches!(exec, Err(Error::Forbidden(_))),
                    "host.exec as {role:?}: {exec:?}"
                ),
                _ => assert!(
                    matches!(exec, Err(Error::InvalidParams(_))),
                    "host.exec as {role:?}: {exec:?}"
                ),
            }
        }
    }

    /// The unbound-refusal tests observe the production behaviour — the
    /// plain `Forbidden` — which the armed seam turns into an abort. CI's
    /// coverage jobs run the suite with [`ASSERT_BOUND_CALLER_ENV`] set, so
    /// when it is, this re-runs `test` (its full test-harness name) in
    /// a copy of this binary with the variable removed, asserts that it
    /// passed, and answers `true` so the caller returns; unarmed (locally,
    /// and inside that child) it answers `false` and the caller runs its
    /// body inline. A re-exec rather than `remove_var`: the harness is
    /// multi-threaded.
    pub(super) fn reran_unarmed(test: &str) -> bool {
        if std::env::var_os(ASSERT_BOUND_CALLER_ENV).is_none() {
            return false;
        }
        let exe = std::env::current_exe().expect("test binary");
        let out = std::process::Command::new(exe)
            .args(["--exact", test, "--nocapture"])
            .env_remove(ASSERT_BOUND_CALLER_ENV)
            .output()
            .expect("run unarmed child");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("1 passed"),
            "unarmed `{test}`: {:?}\n{stdout}\n{}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
        true
    }

    /// Brief AC (multiplayer w3): an unbound context — no entry point bound a
    /// `Caller` — is `Forbidden` (`-32003`) on every gate class and every
    /// membership-narrowing read, never treated as the primary user. The
    /// same calls pass as the daemon, so the refusal is the missing binding
    /// and not the fixture.
    #[tokio::test]
    async fn unbound_caller_is_forbidden_on_every_gate() {
        // Unarmed: the production behaviour under test is the refusal, not
        // the test seam's abort.
        if reran_unarmed("capability::tests::unbound_caller_is_forbidden_on_every_gate") {
            return;
        }
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        assert_eq!(intent_core::current_caller(), None);
        let agent = AgentId::new();
        let unbound: Vec<(&str, Result<()>)> = vec![
            ("require_member", f.services.require_member(&f.ws).await),
            (
                "require_owner",
                f.services.require_owner(&f.ws, "workspace.delete").await,
            ),
            (
                "require_administrator",
                Services::require_administrator("git.clone"),
            ),
            (
                "require_agent_member",
                f.services.require_agent_member(&agent).await,
            ),
            (
                "require_agent_owner",
                f.services.require_agent_owner(&agent, "agent.delete").await,
            ),
            (
                "require_member_repo_path",
                f.services.require_member_repo_path("/", "git.pull").await,
            ),
            (
                "visible_workspace_ids",
                f.services.visible_workspace_ids().await.map(drop),
            ),
            (
                "owned_workspace_ids",
                f.services.owned_workspace_ids().await.map(drop),
            ),
            (
                "skill.list",
                f.services.skill_list(f.ws.clone()).await.map(drop),
            ),
            (
                "workspace.get",
                f.services.get_workspace(f.ws.clone()).await.map(drop),
            ),
            (
                "workspace.list",
                f.services
                    .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
                    .await
                    .map(drop),
            ),
            (
                "workspace.delete",
                f.services.delete_workspace(f.ws.clone()).await.map(drop),
            ),
            (
                "workspace.archive",
                f.services
                    .archive_workspace(f.ws.clone(), None)
                    .await
                    .map(drop),
            ),
            (
                "workspace.members.remove",
                f.services
                    .workspace_members_remove(f.ws.clone(), f.outsider.clone())
                    .await
                    .map(drop),
            ),
            (
                "workspace.members.add",
                f.services
                    .workspace_members_add(f.ws.clone(), f.outsider.clone())
                    .await
                    .map(drop),
            ),
            (
                "principal.list",
                f.services.principal_list().await.map(drop),
            ),
            (
                "host.exec",
                f.services
                    .host_exec(f.ws.clone(), json!({}))
                    .await
                    .map(drop),
            ),
        ];
        for (gate, outcome) in unbound {
            assert_eq!(cell(&outcome), "forbidden", "{gate} unbound: {outcome:?}");
            assert_eq!(outcome.unwrap_err().code(), -32003, "{gate} unbound");
        }
        // The fixture itself is fine: the daemon passes the same gates.
        assert_eq!(
            cell(
                &f.run(
                    Role::Daemon,
                    f.services.require_owner(&f.ws, "workspace.delete")
                )
                .await
            ),
            "ok"
        );
        assert!(f
            .run(Role::Daemon, f.services.visible_workspace_ids())
            .await
            .expect("visible ids")
            .is_none());
    }

    /// Multiplayer w5: the presence entry points sit behind the same
    /// fail-closed binding. Unbound, `presence.update`,
    /// `note.presence.subscribe`, `note.presence.update` and
    /// `presence.snapshot` are `Forbidden` (`-32003`) before any table or
    /// membership read. Bound as a non-member, a focus on / subscribe to /
    /// snapshot of a workspace the caller is not a member of is `NotFound`
    /// (indistinguishable from a missing id) and a caret without a lease is
    /// `InvalidParams`; the collaborator passes the same calls.
    #[tokio::test]
    async fn presence_entry_points_fail_closed_unbound_and_refuse_non_members() {
        if reran_unarmed(
            "capability::tests::presence_entry_points_fail_closed_unbound_and_refuse_non_members",
        ) {
            return;
        }
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        assert_eq!(intent_core::current_caller(), None);
        let note = || intent_core::NoteId::from("spec");
        let focus = json!({ "focus": [{ "workspaceId": f.ws.as_str() }] });
        let caret = json!({ "rev": 1, "anchor": 0, "head": 0 });
        let unbound: Vec<(&str, Result<()>)> = vec![
            (
                "presence.update",
                f.services
                    .presence_update("conn-unbound".to_string(), focus.clone())
                    .await
                    .map(drop),
            ),
            (
                "note.presence.subscribe",
                f.services
                    .note_presence_join(
                        "conn-unbound".to_string(),
                        "lease-1".to_string(),
                        f.ws.clone(),
                        note(),
                    )
                    .await
                    .map(drop),
            ),
            (
                "note.presence.update",
                f.services
                    .note_presence_update(
                        "conn-unbound".to_string(),
                        f.ws.clone(),
                        note(),
                        caret.clone(),
                    )
                    .await
                    .map(drop),
            ),
            (
                "presence.snapshot",
                f.services.presence_snapshot(f.ws.clone()).await.map(drop),
            ),
        ];
        for (gate, outcome) in unbound {
            assert_eq!(cell(&outcome), "forbidden", "{gate} unbound: {outcome:?}");
            assert_eq!(outcome.unwrap_err().code(), -32003, "{gate} unbound");
        }

        // A bound non-member with a hello'd connection.
        f.run(
            Role::NonMember,
            f.services.presence_connect("conn-outsider".to_string()),
        )
        .await
        .expect("outsider hello");
        let refused = f
            .run(
                Role::NonMember,
                f.services
                    .presence_update("conn-outsider".to_string(), focus.clone()),
            )
            .await;
        assert_eq!(
            cell(&refused),
            "not-found",
            "presence.update focus: {refused:?}"
        );
        let refused = f
            .run(
                Role::NonMember,
                f.services.note_presence_join(
                    "conn-outsider".to_string(),
                    "lease-1".to_string(),
                    f.ws.clone(),
                    note(),
                ),
            )
            .await;
        assert_eq!(
            cell(&refused),
            "not-found",
            "note.presence.subscribe: {refused:?}"
        );
        let refused = f
            .run(Role::NonMember, f.services.presence_snapshot(f.ws.clone()))
            .await;
        assert_eq!(
            cell(&refused),
            "not-found",
            "presence.snapshot: {refused:?}"
        );
        let refused = f
            .run(
                Role::NonMember,
                f.services.note_presence_update(
                    "conn-outsider".to_string(),
                    f.ws.clone(),
                    note(),
                    caret.clone(),
                ),
            )
            .await;
        assert_eq!(
            cell(&refused),
            "not-found",
            "note.presence.update: {refused:?}"
        );

        // The collaborator passes every one of them.
        f.run(
            Role::Collaborator,
            f.services.presence_connect("conn-collab".to_string()),
        )
        .await
        .expect("collaborator hello");
        let ok = f
            .run(
                Role::Collaborator,
                f.services.presence_update("conn-collab".to_string(), focus),
            )
            .await;
        assert_eq!(cell(&ok), "ok", "presence.update: {ok:?}");
        let ok = f
            .run(
                Role::Collaborator,
                f.services.note_presence_join(
                    "conn-collab".to_string(),
                    "lease-1".to_string(),
                    f.ws.clone(),
                    note(),
                ),
            )
            .await;
        assert_eq!(cell(&ok), "ok", "note.presence.subscribe: {ok:?}");
        let ok = f
            .run(
                Role::Collaborator,
                f.services.note_presence_update(
                    "conn-collab".to_string(),
                    f.ws.clone(),
                    note(),
                    caret,
                ),
            )
            .await;
        assert_eq!(cell(&ok), "ok", "note.presence.update: {ok:?}");
        let ok = f
            .run(
                Role::Collaborator,
                f.services.presence_snapshot(f.ws.clone()),
            )
            .await;
        assert_eq!(cell(&ok), "ok", "presence.snapshot: {ok:?}");
    }

    /// Set by [`armed_seam_aborts_on_detached_unbound_gate`] when it
    /// re-executes this test binary; [`detached_unbound_probe_child`] is a
    /// no-op without it.
    const PROBE_CHILD_ENV: &str = "INTENTD_CALLER_PROBE_CHILD";

    /// Child half of the abort probe: evaluates a gate unbound on a
    /// *detached* task — the `JoinHandle` is dropped, nothing awaits it —
    /// and then reports that the process is still alive. Unarmed, the task's
    /// `Forbidden` is swallowed and the child exits 0, which is exactly the
    /// silent degradation the seam exists to catch.
    #[tokio::test]
    async fn detached_unbound_probe_child() {
        if std::env::var_os(PROBE_CHILD_ENV).is_none() {
            return;
        }
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        let services = f.services.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        drop(tokio::spawn(async move {
            let outcome = services
                .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
                .await
                .map(|w| w.len());
            let _ = tx.send(format!("{outcome:?}"));
        }));
        let outcome = rx.await.expect("detached task reported");
        println!("probe-alive: {outcome}");
    }

    /// Armed, the seam aborts the whole process on an unbound gate even when
    /// the miss happens on a detached task: a panic would only unwind that
    /// task and leave the daemon running (and an e2e suite green). Runs the
    /// probe child twice — unarmed as the positive control (alive, plain
    /// `Forbidden`), then armed (dies by `SIGABRT` naming the seam).
    #[test]
    fn armed_seam_aborts_on_detached_unbound_gate() {
        let exe = std::env::current_exe().expect("test binary");
        // An aborted child never sweeps its `TempDb`; root it under a dir
        // the parent sweeps.
        let scratch = crate::test_support::test_tempdir("intentd-caller-probe-");
        let run = |armed: bool| {
            let mut cmd = std::process::Command::new(&exe);
            cmd.args([
                "--exact",
                "capability::tests::detached_unbound_probe_child",
                "--nocapture",
            ])
            .env(PROBE_CHILD_ENV, "1")
            .env("TMPDIR", scratch.path())
            .env_remove(ASSERT_BOUND_CALLER_ENV);
            if armed {
                cmd.env(ASSERT_BOUND_CALLER_ENV, "1");
            }
            cmd.output().expect("run probe child")
        };

        let unarmed = run(false);
        let stdout = String::from_utf8_lossy(&unarmed.stdout);
        assert!(
            unarmed.status.success(),
            "unarmed probe: {:?}\n{stdout}\n{}",
            unarmed.status,
            String::from_utf8_lossy(&unarmed.stderr)
        );
        assert!(
            stdout.contains("probe-alive: Err(Forbidden("),
            "unarmed probe stdout: {stdout}"
        );

        let armed = run(true);
        let stderr = String::from_utf8_lossy(&armed.stderr);
        assert!(!armed.status.success(), "armed probe survived: {stderr}");
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(
                armed.status.signal(),
                Some(libc::SIGABRT),
                "armed probe: {:?}\n{stderr}",
                armed.status
            );
        }
        assert!(
            !String::from_utf8_lossy(&armed.stdout).contains("probe-alive"),
            "armed probe reported alive"
        );
        assert!(
            stderr.contains(ASSERT_BOUND_CALLER_ENV) && stderr.contains("aborting"),
            "armed probe stderr: {stderr}"
        );
    }

    /// Cross-workspace visibility: a collaborator caller sees exactly its
    /// member workspaces on `workspace.list`; every other caller sees all.
    #[tokio::test]
    async fn visibility_by_role() {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        for role in ROLES {
            let listed: HashSet<WorkspaceId> = f
                .run(
                    role,
                    f.services
                        .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED),
                )
                .await
                .expect("workspace.list")
                .into_iter()
                .map(|w| w.id)
                .collect();
            let sees_member = listed.contains(&f.ws);
            let sees_other = listed.contains(&f.other_ws);
            match role {
                Role::Owner | Role::Collaborator => {
                    assert!(sees_member && !sees_other, "{role:?}: {listed:?}");
                }
                Role::NonMember => assert!(listed.is_empty(), "{role:?}: {listed:?}"),
                Role::Administrator | Role::Agent | Role::Daemon => {
                    assert!(sees_member && sees_other, "{role:?}: {listed:?}");
                }
            }
        }
        let ids = f
            .run(Role::Collaborator, f.services.visible_workspace_ids())
            .await
            .expect("visible ids")
            .expect("constrained");
        assert_eq!(ids, HashSet::from([f.ws.clone()]));
        assert!(f
            .run(Role::Administrator, f.services.visible_workspace_ids())
            .await
            .expect("visible ids")
            .is_none());
    }

    /// `workspace.findByPullRequest` is narrowed exactly like `workspace.list`:
    /// with both fixture workspaces linked to one PR, a collaborator sees
    /// only its member workspace and a non-member nothing; administrators,
    /// agents and the daemon see both, most recently linked first. A non-PR
    /// URL is `InvalidParams` for every caller.
    #[tokio::test]
    async fn find_by_pull_request_visibility_by_role() {
        const PR: &str = "https://github.com/intent-hq/intentd/pull/7";
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        for ws in [&f.other_ws, &f.ws] {
            sqlx::query("UPDATE workspace SET pr_url = ? WHERE id = ?")
                .bind(PR)
                .bind(ws.as_str())
                .execute(f.services.store().write_pool())
                .await
                .expect("link workspace");
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        }
        for role in ROLES {
            let found: Vec<WorkspaceId> = f
                .run(
                    role,
                    f.services
                        .find_workspaces_by_pull_request(format!("{PR}/files"), false),
                )
                .await
                .expect("workspace.findByPullRequest")
                .into_iter()
                .map(|w| w.id)
                .collect();
            match role {
                Role::Owner | Role::Collaborator => {
                    assert_eq!(found, std::slice::from_ref(&f.ws), "{role:?}");
                }
                Role::NonMember => assert!(found.is_empty(), "{role:?}: {found:?}"),
                Role::Administrator | Role::Agent | Role::Daemon => {
                    assert_eq!(found, [f.ws.clone(), f.other_ws.clone()], "{role:?}");
                }
            }
            let bad = f
                .run(
                    role,
                    f.services.find_workspaces_by_pull_request(
                        "https://github.com/o/r/issues/7".into(),
                        false,
                    ),
                )
                .await;
            assert!(
                matches!(bad, Err(Error::InvalidParams(_))),
                "{role:?}: {bad:?}"
            );
        }
    }

    /// `workspace.members.list` by the primary user whose cached row has no
    /// GitHub login spawns the same rate-limited background identity
    /// refresh `principal.me` does (intent-hq/intent#5534). The stub's
    /// `GET /user` is held by a test-controlled gate so the assertions are
    /// deterministic: the triggering list AND a second list inside the
    /// refresh interval both return while the fetch is still in flight
    /// (serving the cached, login-less row), exactly one fetch was started,
    /// and only once the gate opens does a later list carry the attached
    /// `login` / `displayName` / `avatarUrl` — still one `GET /user`.
    #[tokio::test]
    async fn members_list_refreshes_the_primary_identity_off_path() {
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let primary = store.get_primary_principal().await.expect("primary");
        assert!(
            primary.login.is_none(),
            "a fresh primary row has no identity"
        );
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let forge = std::sync::Arc::new(crate::tests::pr::StubForge::with_get_user_gate(
            gate.clone(),
        ));
        let services = Services::new_isolated(store.clone()).with_source_control(forge.clone());
        let (services, primary, ws) = (&services, &primary, &ws);
        let list = |what: &'static str| async move {
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(1)),
                with_caller(
                    Caller::Wire {
                        principal_id: primary.id.clone(),
                        host_role: intent_core::HostRole::Owner,
                    },
                    services.workspace_members_list_op(ws),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("{what}: blocked on the refresh"))
            .expect(what)
        };
        let fetches = || forge.get_user_calls.load(Ordering::SeqCst);

        // The triggering list returns while `GET /user` is held: it never
        // waits on the refresh and serves the cached row.
        let first = list("first list").await;
        assert_eq!(first["members"][0]["principalId"], json!(primary.id.0));
        assert_eq!(first["members"][0]["login"], Value::Null);
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                while fetches() == 0 {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("the refresh was spawned");

        // A second list while the fetch is still held: served from the
        // cache, and the interval gate spawns no second refresh.
        let second = list("second list").await;
        assert_eq!(second["members"][0]["login"], Value::Null);
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            fetches(),
            1,
            "the second list inside the interval spawns nothing"
        );
        assert!(
            store
                .get_primary_principal()
                .await
                .expect("primary")
                .login
                .is_none(),
            "nothing is persisted while the fetch is held"
        );

        // Open the gate: the detached refresh completes and persists the
        // identity; a later list carries it.
        gate.add_permits(1);
        let attached = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    let p = store.get_primary_principal().await.expect("primary");
                    if p.login.is_some() {
                        break p;
                    }
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("the background refresh attaches the identity");
        assert_eq!(attached.login.as_deref(), Some("octocat"));

        let later = list("later list").await;
        assert_eq!(later["members"][0]["login"], json!("octocat"));
        assert_eq!(later["members"][0]["displayName"], json!("The Octocat"));
        assert_eq!(
            later["members"][0]["avatarUrl"],
            json!("https://avatars.example/u/1")
        );
        assert_eq!(
            fetches(),
            1,
            "one refresh for three lists inside the interval"
        );
    }

    /// Unshare: removal by the owner drops the member's role and answers its
    /// next read with `NotFound`; the owner row itself cannot be removed.
    #[tokio::test]
    async fn remove_member_revokes_visibility() {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        let removed = f
            .run(
                Role::Owner,
                f.services
                    .workspace_members_remove(f.ws.clone(), f.collaborator.clone()),
            )
            .await
            .expect("remove");
        assert_eq!(removed["removed"], true);
        let after = f
            .run(Role::Collaborator, f.services.get_workspace(f.ws.clone()))
            .await;
        assert_eq!(cell(&after), "not-found");
        let again = f
            .run(
                Role::Owner,
                f.services
                    .workspace_members_remove(f.ws.clone(), f.collaborator.clone()),
            )
            .await
            .expect("remove again");
        assert_eq!(again["removed"], false);
        let self_remove = f
            .run(
                Role::Owner,
                f.services
                    .workspace_members_remove(f.ws.clone(), f.owner.clone()),
            )
            .await;
        assert!(
            matches!(self_remove, Err(Error::InvalidParams(_))),
            "{self_remove:?}"
        );
    }

    /// Direct member add: the owner attaches a credentialed guest, which
    /// answers `{ added: true, memberCount }`, publishes the
    /// `addedPrincipalId` `workspace:updated`, and makes the guest's next
    /// read succeed; a second add is `{ added: false }` and publishes
    /// nothing. An unknown principal, the primary principal and a guest
    /// without an active credential — including one already seated whose
    /// credentials were since revoked — are `InvalidParams`.
    #[tokio::test]
    async fn add_member_grants_visibility_and_is_idempotent() {
        let tmp = TempDb::new();
        let mut f = fixture(&tmp).await;
        let bus = crate::events::EventBus::new(f.services.store.clone());
        f.services = f.services.with_event_bus(bus.clone());
        let mut events = bus.subscribe(crate::events::SubscriptionFilter {
            event_types: vec!["workspace:updated".into()],
            workspace_id: Some(f.ws.0.clone()),
            ..Default::default()
        });
        let add = |principal: &PrincipalId| {
            f.run(
                Role::Owner,
                f.services
                    .workspace_members_add(f.ws.clone(), principal.clone()),
            )
        };

        // No credential yet: refused, still a non-member.
        let refused = add(&f.outsider).await.unwrap_err();
        assert!(
            matches!(refused, Error::InvalidParams(ref m) if m.contains("no active credential")),
            "{refused:?}"
        );
        assert_eq!(
            cell(
                &f.run(Role::NonMember, f.services.get_workspace(f.ws.clone()))
                    .await
            ),
            "not-found"
        );
        let unknown = add(&PrincipalId::new()).await.unwrap_err();
        assert!(
            matches!(unknown, Error::InvalidParams(ref m) if m.contains("unknown principal")),
            "{unknown:?}"
        );
        let primary = add(&f.primary).await.unwrap_err();
        assert!(
            matches!(primary, Error::InvalidParams(ref m) if m.contains("primary principal")),
            "{primary:?}"
        );

        f.services
            .store
            .insert_principal_credential(&f.outsider, &"a".repeat(64))
            .await
            .expect("outsider credential");
        let added = add(&f.outsider).await.expect("add");
        // owner + demoted primary + collaborator + the new guest
        assert_eq!(added, json!({ "added": true, "memberCount": 4 }));
        let batch = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            events.recv(),
        )
        .await
        .expect("event in time")
        .expect("event batch");
        let ev = batch
            .iter()
            .find(|e| e.data["changes"]["addedPrincipalId"] == json!(f.outsider.0))
            .unwrap_or_else(|| panic!("member event: {batch:?}"));
        assert_eq!(ev.data["workspaceId"], json!(f.ws.0));
        assert_eq!(ev.data["changes"]["members"], json!(true));
        assert_eq!(ev.data["changes"]["memberCount"], json!(4));
        let after = f
            .run(Role::NonMember, f.services.get_workspace(f.ws.clone()))
            .await
            .expect("now a member");
        assert_eq!(
            after.membership.as_ref().and_then(|m| m.my_role),
            Some(WorkspaceRole::Collaborator)
        );

        let again = add(&f.outsider).await.expect("add again");
        assert_eq!(again, json!({ "added": false, "memberCount": 4 }));
        assert!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_millis(300)),
                events.recv()
            )
            .await
            .is_err(),
            "an idempotent add publishes nothing"
        );

        // Seated, then every credential revoked: the credential predicate
        // has no already-member exception, so the add is `InvalidParams`
        // rather than `added: false`, publishes nothing, and leaves the
        // existing row alone.
        f.services
            .store
            .revoke_all_principal_credentials(&f.outsider)
            .await
            .expect("revoke outsider");
        let seated_revoked = add(&f.outsider).await.unwrap_err();
        assert!(
            matches!(seated_revoked, Error::InvalidParams(ref m) if m.contains("no active credential")),
            "{seated_revoked:?}"
        );
        assert!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_millis(300)),
                events.recv()
            )
            .await
            .is_err(),
            "a refused add publishes nothing"
        );
        assert_eq!(
            f.services
                .store
                .get_workspace_member_role(&f.ws, &f.outsider)
                .await
                .expect("role"),
            Some(WorkspaceRole::Collaborator),
            "the refusal writes nothing"
        );
    }
}

/// The host the owner's app maps to the daemon; a guest's loopback
/// navigation of a shared tab is always dispatched with it.
const DAEMON_LOOPBACK_HOST: &str = "daemon.localhost";

/// The loopback hosts the owner's app rewrites to the daemon (cloudlands-fe
/// `loopback-rewrite.ts`), compared to the URL's host as written.
const DAEMON_LOOPBACK_SPELLINGS: [&str; 4] =
    [DAEMON_LOOPBACK_HOST, "localhost", "127.0.0.1", "[::1]"];

/// Whether `url` names its host as one of [`DAEMON_LOOPBACK_SPELLINGS`]
/// exactly as written (ASCII case aside): the parser canonicalises
/// `0x7f.0.0.1` to `127.0.0.1`, but the owner's app does not, so the raw
/// authority must match too. Userinfo is refused.
fn is_daemon_loopback_spelling(url: &str, parsed: &url::Url) -> bool {
    let Some(host) = parsed.host_str() else {
        return false;
    };
    let raw = url.trim_matches(|c: char| c <= ' ');
    let Some((_, rest)) = raw.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#', '\\']).next().unwrap_or_default();
    if authority.contains('@') {
        return false;
    }
    let raw_host = if authority.starts_with('[') {
        authority.split_inclusive(']').next().unwrap_or_default()
    } else {
        authority.split(':').next().unwrap_or_default()
    };
    raw_host.eq_ignore_ascii_case(host)
        && DAEMON_LOOPBACK_SPELLINGS
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(raw_host))
}

/// Where a guest may send another client's browser tab
/// ([`Services::require_guest_navigation_url`]).
#[derive(Debug, PartialEq, Eq)]
enum NavigationHost {
    /// Allowed.
    Public,
    /// Allowed only on a port a workspace service serves to guests.
    Loopback,
    /// Refused: a private or local address of the named kind.
    Private(&'static str),
}

/// Classify a parsed URL host. Domains: `localhost` / `*.localhost` are
/// loopback; a single label and `.local`, `.lan`, `.internal`, `.home.arpa`
/// are local. IPv4: `127/8` is loopback; `0/8`, `10/8`, `172.16/12`,
/// `192.168/16`, `169.254/16` and `100.64/10` are private. IPv6: `::1` is
/// loopback; `::`, `fc00::/7` and `fe80::/10` are private, and an
/// IPv4-mapped address is classified as its IPv4 form.
fn navigation_host_class(host: &url::Host<&str>) -> NavigationHost {
    match *host {
        url::Host::Domain(domain) => {
            let domain = domain.trim_end_matches('.').to_ascii_lowercase();
            if domain == "localhost" || domain.ends_with(".localhost") {
                NavigationHost::Loopback
            } else if !domain.contains('.') {
                NavigationHost::Private("single-label host")
            } else if [".local", ".lan", ".internal", ".home.arpa"]
                .iter()
                .any(|suffix| domain.ends_with(suffix))
            {
                NavigationHost::Private("local network host")
            } else {
                NavigationHost::Public
            }
        }
        url::Host::Ipv4(ip) => ipv4_class(ip),
        url::Host::Ipv6(ip) => {
            if let Some(v4) = ip.to_ipv4_mapped() {
                return ipv4_class(v4);
            }
            let first = ip.segments()[0];
            if ip.is_loopback() {
                NavigationHost::Loopback
            } else if ip.is_unspecified() {
                NavigationHost::Private("unspecified")
            } else if first & 0xfe00 == 0xfc00 {
                NavigationHost::Private("unique local IPv6")
            } else if first & 0xffc0 == 0xfe80 {
                NavigationHost::Private("link-local IPv6")
            } else {
                NavigationHost::Public
            }
        }
    }
}

fn ipv4_class(ip: std::net::Ipv4Addr) -> NavigationHost {
    let [a, b, ..] = ip.octets();
    if a == 127 {
        NavigationHost::Loopback
    } else if a == 0 {
        NavigationHost::Private("unspecified")
    } else if a == 10 || (a == 172 && (16..=31).contains(&b)) || (a == 192 && b == 168) {
        NavigationHost::Private("private IPv4")
    } else if a == 169 && b == 254 {
        NavigationHost::Private("link-local IPv4")
    } else if a == 100 && (64..=127).contains(&b) {
        NavigationHost::Private("shared IPv4")
    } else {
        NavigationHost::Public
    }
}

#[cfg(test)]
mod navigation_host_tests {
    use super::{is_daemon_loopback_spelling, navigation_host_class, NavigationHost};

    fn daemon_spelling(url: &str) -> bool {
        is_daemon_loopback_spelling(url, &url::Url::parse(url).unwrap())
    }

    #[test]
    fn only_the_rewritten_loopback_spellings_reach_the_daemon() {
        for url in [
            "http://daemon.localhost:5173/",
            "http://localhost:5173/app?x=1#h",
            "http://LOCALHOST:5173/",
            "https://127.0.0.1:8443",
            "http://[::1]:3000/",
            "http://localhost/",
        ] {
            assert!(daemon_spelling(url), "{url}");
        }
        for url in [
            "http://client.localhost:5173/",
            "http://foo.localhost:5173/",
            "http://localhost.:5173/",
            "http://daemon.localhost.:5173/",
            "http://127.0.0.2:5173/",
            "http://0x7f.0.0.1:5173/",
            "http://0x7f.1:5173/",
            "http://2130706433:5173/",
            "http://127.1:5173/",
            "http://[::ffff:127.0.0.1]:5173/",
            "http://[0:0:0:0:0:0:0:1]:5173/",
            "http://user@localhost:5173/",
            "http://lo%63alhost:5173/",
        ] {
            assert!(!daemon_spelling(url), "{url}");
        }
    }

    fn class(url: &str) -> NavigationHost {
        navigation_host_class(&url::Url::parse(url).unwrap().host().unwrap())
    }

    #[test]
    fn classifies_guest_navigation_hosts() {
        for url in [
            "http://localhost:1/",
            "http://app.localhost/",
            "http://127.0.0.1/",
            "http://0x7f.1/",
            "http://2130706433/",
            "http://[::1]/",
            "http://[::ffff:127.0.0.1]/",
        ] {
            assert_eq!(class(url), NavigationHost::Loopback, "{url}");
        }
        for url in [
            "http://10.0.0.1/",
            "http://172.16.0.1/",
            "http://172.31.255.255/",
            "http://192.168.1.1/",
            "http://169.254.169.254/",
            "http://100.64.0.1/",
            "http://100.127.255.255/",
            "http://0.0.0.0/",
            "http://0.1.2.3/",
            "http://[::]/",
            "http://[fc00::1]/",
            "http://[fd12:3456::1]/",
            "http://[fe80::1]/",
            "http://[febf::1]/",
            "http://[::ffff:10.0.0.1]/",
            "http://[::ffff:192.168.0.1]/",
            "http://[::ffff:169.254.0.1]/",
            "http://printer.local/",
            "http://nas.lan/",
            "http://svc.internal/",
            "http://router.home.arpa/",
            "http://intranet/",
            "http://intranet./",
            "http://Printer.LOCAL./",
        ] {
            assert!(matches!(class(url), NavigationHost::Private(_)), "{url}");
        }
        for url in [
            "https://example.com/",
            "http://8.8.8.8/",
            "http://172.32.0.1/",
            "http://100.128.0.1/",
            "http://192.169.0.1/",
            "http://[2001:db8::1]/",
            "http://[fec0::1]/",
            "https://local.example.com/",
        ] {
            assert_eq!(class(url), NavigationHost::Public, "{url}");
        }
    }
}
