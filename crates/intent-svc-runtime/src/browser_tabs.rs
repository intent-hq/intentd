//! `services::browser_tabs` — the daemon-owned browser tab registry (REV-2
//! Model 2 & 6, intent-hq/intent#461). Persistence lives in
//! `intent-store::browser_tab_repo`; this module owns the host-reporting
//! semantics' event emission: `browser:tab-opened` / `browser:tab-updated
//! { changes }` / `browser:tab-closed`, workspace-scoped with the
//! self-sufficient `{ tab, changes? }` payload, attributed to the reporting
//! host (`actor.id` = its `clientId`) unless the report arrives on a bound
//! wire principal's connection, in which case the event bus re-stamps the
//! actor with that principal (multiplayer w4) and the host stays
//! identifiable through `tab.hostClientId`. The connection→host binding
//! (which `clientId` is reporting) is a transport concern.
//!
//! Every mutation's events commit in its store transaction
//! ([`intent_store::TxEvents`]) and reach the bus after the commit, so the
//! event log's seq order is the rows' commit order across every process of
//! a tenant: a subscriber never sees an event for a row state the database
//! has already moved past (e.g. `tab-closed` for an id followed by a stale
//! `tab-opened` from an earlier snapshot). `Services::browser_tab_gate`
//! still serializes this process's mutations, so the checks each makes
//! before its write (workspace access, the claim's commit host, the
//! superseded hosts' liveness) see the previous mutation's outcome.

use std::collections::{HashMap, HashSet};

use intent_core::events::{BROWSER_TAB_CLOSED, BROWSER_TAB_OPENED, BROWSER_TAB_UPDATED};
use intent_core::BrowserTabSyncResult;
use intent_core::{
    now_iso, ActorType, AgentId, BrowserTab, BrowserTabInput, BrowserTabUpsertOutcome, ClientId,
    Error, EventActor, PrincipalId, Result, ReverseDispatchError, ReverseTarget, WorkspaceId,
};
use intent_store::{NewEvent, TxEvents};
use serde_json::{json, Value};

use intent_services::feature_api::{EventBus, Services};
use intent_services::tx_events::TxEventPlan;

/// The `browser.exec` action the daemon answers itself from the registry.
pub(crate) const LIST_TABS_ACTION: &str = "listTabs";

/// Browser-tab routing and agent-side tab operations, on [`Services`].
pub(crate) trait BrowserTabRoutingExt {
    async fn browser_client_navigation_only(&self, client: &ClientId) -> Result<bool>;
    async fn browser_tab_route_target(&self, tab: &BrowserTab) -> Result<ReverseTarget>;
    async fn browser_tab_required(
        &self,
        method: &str,
        tab_id: &str,
    ) -> Result<(BrowserTab, Option<PrincipalId>)>;
    async fn require_browser_workspace(
        &self,
        workspace: &WorkspaceId,
    ) -> Result<Option<PrincipalId>>;
    async fn browser_tab_dispatch(
        &self,
        method: &str,
        tab: &BrowserTab,
        action: Value,
    ) -> Result<Value>;
    async fn browser_dispatch_error_message(&self, err: ReverseDispatchError) -> String;
    async fn browser_tabs_list_for_agent(
        &self,
        workspace_id: &WorkspaceId,
        scope: Option<&str>,
        agent_id: Option<&AgentId>,
    ) -> Result<Value>;
    async fn browser_tab_claim_migrate(
        &self,
        tab_id: &str,
        executed_on: &ClientId,
        agent_id: Option<&AgentId>,
    ) -> Result<()>;
    async fn claim_commit_host(
        &self,
        workspace_id: &WorkspaceId,
        executed_on: &ClientId,
        pin: Option<&ClientId>,
    ) -> Result<ClientId>;
    async fn browser_tabs_migrate_claimed(
        &self,
        workspace_id: &WorkspaceId,
        new_host: &ClientId,
    ) -> Result<()>;
    async fn browser_tab_force_close(&self, tab_id: &str) -> Result<Option<BrowserTab>>;
    async fn browser_tabs_rehome_superseded(
        &self,
        client_id: &ClientId,
        superseded: Vec<ClientId>,
    ) -> Result<usize>;
}

impl BrowserTabRoutingExt for Services {
    async fn browser_client_navigation_only(&self, client: &ClientId) -> Result<bool> {
        if self
            .store()
            .list_browser_tabs_by_host(client)
            .await?
            .iter()
            .any(|tab| tab.navigation_only)
        {
            return Ok(true);
        }
        let capabilities = if let Some(live) = self.feature_reverse_dispatch().and_then(|d| {
            d.live_clients()
                .into_iter()
                .find(|c| &c.client_id == client)
        }) {
            live.capabilities
        } else {
            self.store()
                .get_client(client)
                .await?
                .map(|c| c.capabilities)
                .unwrap_or_default()
        };
        Ok(capabilities["browserNavigation"] == true && capabilities["browserExec"] != true)
    }

    /// Existing-tab navigation stays on its physical host. Preserve pin
    /// diagnostics when the desktop assignment agrees with that host.
    async fn browser_tab_route_target(&self, tab: &BrowserTab) -> Result<ReverseTarget> {
        if tab.owner_agent_id.is_some() && !tab.navigation_only {
            let target = self.driving_client_target(&tab.workspace_id).await?;
            if matches!(&target, ReverseTarget::Client(id) | ReverseTarget::Pinned(id) if id == &tab.host_client_id)
            {
                return Ok(target);
            }
        }
        Ok(ReverseTarget::Client(tab.host_client_id.clone()))
    }

    /// The open registry row for `tab_id`, or the `-32602` the tab-addressed
    /// `browser.*` methods answer for an unknown / tombstoned id.
    ///
    /// Also returns the caller's principal when it is a workspace guest
    /// (`guestBrowserTabs: 1`), so the method applies the guest limits.
    async fn browser_tab_required(
        &self,
        method: &str,
        tab_id: &str,
    ) -> Result<(BrowserTab, Option<PrincipalId>)> {
        let tab =
            self.store().get_browser_tab(tab_id).await?.ok_or_else(|| {
                Error::InvalidParams(format!("{method}: tab not found: {tab_id}"))
            })?;
        let guest = self.require_browser_workspace(&tab.workspace_id).await?;
        Ok((tab, guest))
    }

    /// Browser transport used to be administrator-only. Retain internal callers
    /// while checking the actual resource for every non-administrator wire call:
    /// a host member needs workspace management authority, a workspace guest
    /// (`guestBrowserTabs: 1`) current membership of a live workspace. Returns
    /// the guest's principal, so callers can apply the guest-only limits.
    async fn require_browser_workspace(
        &self,
        workspace: &WorkspaceId,
    ) -> Result<Option<PrincipalId>> {
        if !intent_services::feature_api::event_ops::is_collaborator_caller() {
            return Ok(None);
        }
        if let Some(guest) = self.browser_guest_caller().await? {
            self.require_guest_browser_member(&guest, workspace).await?;
            return Ok(Some(guest));
        }
        self.require_workspace_manager(workspace, "browser").await?;
        Ok(None)
    }

    /// Dispatch one `browser.exec` action about `tab` to its routing target
    /// ([`Self::browser_tab_route_target`]) and return the FE's raw envelope.
    /// The attribution `workspaceId` / `tabId` are threaded so the host sees
    /// the client-triggered envelope shape; an offline target is
    /// `Error::Internal` worded by [`Self::browser_dispatch_error_message`].
    async fn browser_tab_dispatch(
        &self,
        method: &str,
        tab: &BrowserTab,
        action: Value,
    ) -> Result<Value> {
        let Some(dispatch) = self.feature_reverse_dispatch().cloned() else {
            return Err(Error::Internal(format!("{method}: no client connected")));
        };
        let target = self.browser_tab_route_target(tab).await?;
        let params = json!({
            "workspaceId": tab.workspace_id.0,
            "tabId": tab.tab_id,
            "actions": [action],
        });
        match dispatch.dispatch("browser.exec", params, target).await {
            Ok(response) => Ok(response),
            Err(ReverseDispatchError::NoClient) => {
                Err(Error::Internal(format!("{method}: no client connected")))
            }
            Err(err) => {
                let message = self.browser_dispatch_error_message(err).await;
                Err(Error::Internal(format!("{method}: {message}")))
            }
        }
    }

    /// Word a [`ReverseDispatchError`] for the `browser.*` surfaces (REV-2
    /// Model 5): an offline driving client / host reads `browser client
    /// "<name>" (<clientId>) for this workspace is not connected` whether the
    /// client was pinned or resolved — the name filled from the persisted
    /// `client` row when the registry no longer knows it (a fully offline
    /// client).
    async fn browser_dispatch_error_message(&self, err: ReverseDispatchError) -> String {
        match err {
            ReverseDispatchError::ClientOffline {
                client_id, name, ..
            } => {
                let name = match name {
                    Some(name) => Some(name),
                    None => self
                        .store()
                        .get_client(&client_id)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|c| c.name),
                };
                match name {
                    Some(name) => format!(
                        "browser client \"{name}\" ({}) for this workspace is not connected",
                        client_id.as_str()
                    ),
                    None => format!(
                        "browser client {} for this workspace is not connected",
                        client_id.as_str()
                    ),
                }
            }
            other => other.to_string(),
        }
    }

    /// The agent-facing `listTabs` action answered from the registry (REV-2
    /// Model 5): every open tab of `workspace_id` across hosts, filtered by
    /// `scope` (`"mine"` / `"unclaimed"` / `"all"`, default `all`), shaped
    /// with today's FE field names plus `hostClientId` / `hostName` /
    /// `hostConnected`. Returns the per-action result envelope; `mine`
    /// without an agent caller is the FE's structured action error.
    async fn browser_tabs_list_for_agent(
        &self,
        workspace_id: &WorkspaceId,
        scope: Option<&str>,
        agent_id: Option<&AgentId>,
    ) -> Result<Value> {
        let scope = scope.unwrap_or("all");
        if !matches!(scope, "mine" | "unclaimed" | "all") {
            return Err(Error::InvalidParams(format!(
                "browser.exec: listTabs scope must be \"mine\", \"unclaimed\" or \"all\", got \"{scope}\""
            )));
        }
        if scope == "mine" && agent_id.is_none() {
            return Ok(json!({
                "action": LIST_TABS_ACTION,
                "success": false,
                "error": "listTabs scope \"mine\" requires an agent caller (agentId), but this call carries none — user calls have no owned tabs. Use scope \"all\" or \"unclaimed\" instead.",
            }));
        }
        let tabs = self.store().list_browser_tabs(workspace_id).await?;
        let presence: HashMap<ClientId, Option<String>> = self
            .feature_reverse_dispatch()
            .map(|d| {
                d.live_clients()
                    .into_iter()
                    .map(|c| (c.client_id, c.name))
                    .collect()
            })
            .unwrap_or_default();
        let result: Vec<Value> = tabs
            .iter()
            .filter(|tab| match scope {
                "mine" => tab.owner_agent_id.as_ref() == agent_id,
                "unclaimed" => tab.owner_agent_id.is_none(),
                _ => true,
            })
            .map(|tab| registry_tab_entry(tab, &presence))
            .collect();
        Ok(json!({ "action": LIST_TABS_ACTION, "success": true, "result": result }))
    }

    /// Claim migration (REV-2 Model 5): after `executed_on` — the driving
    /// client when the dispatch started — successfully executed an agent's
    /// `claimTab` on `tab_id`, re-home the row to the workspace's driving
    /// client with `agent_id` as owner and publish `browser:tab-updated {
    /// changes: { hostClientId, ownerAgentId } }`. A tab already hosted
    /// there only records the owner (`changes: { ownerAgentId }`); a row
    /// already in the target state is a no-op with no event.
    ///
    /// The host is validated at **commit** time, under the tab gate: the
    /// driving client is re-resolved and a claim whose dispatch overlapped
    /// a `workspace.setBrowserClient` lands on the *new* driving client
    /// (one host per workspace, Model 3 & 10) rather than on the client
    /// that happened to execute it. Either interleaving with the pin
    /// setter's own claimed-tab migration converges on the new pin.
    async fn browser_tab_claim_migrate(
        &self,
        tab_id: &str,
        executed_on: &ClientId,
        agent_id: Option<&AgentId>,
    ) -> Result<()> {
        /// Host choices before giving up while other processes keep moving
        /// the workspace's pin under this claim.
        const CLAIM_PIN_ATTEMPTS: usize = 3;
        let _gate = self.feature_browser_tab_gate().lock().await;
        let Some(current) = self.store().get_browser_tab(tab_id).await? else {
            return Ok(());
        };
        if current.navigation_only {
            return Err(Error::InvalidParams(
                "native browser tabs cannot be claimed for automation".into(),
            ));
        }
        let plan = self.tx_event_plan().await;
        let mut attempt = 0;
        let (new_host, moved) = loop {
            attempt += 1;
            // The host is chosen by this pin; the write refuses if another
            // process's setter moved it since, and the host is chosen again.
            let pin = self
                .store()
                .workspace_browser_client(&current.workspace_id)
                .await?;
            let new_host = self
                .claim_commit_host(&current.workspace_id, executed_on, pin.as_ref())
                .await?;
            if self.browser_client_navigation_only(&new_host).await? {
                return Err(Error::InvalidParams(
                    "native browser clients cannot host automation tabs".into(),
                ));
            }
            let build = |moved: &Option<(BrowserTab, Value)>| {
                Ok(match &plan {
                    Some(plan) => plan.appendable(claim_events(&new_host, moved.as_ref())),
                    None => Vec::new(),
                })
            };
            let hand_off = match &plan {
                Some(plan) => tab_hand_off(self, plan, Assignment::Always),
                None => std::sync::Arc::new(intent_store::NoHandOff),
            };
            match self
                .store()
                .reassign_browser_tab_host_with_events(
                    tab_id,
                    &new_host,
                    agent_id,
                    pin.as_ref(),
                    TxEvents::new(&build, hand_off),
                )
                .await
            {
                Err(Error::Conflict { .. }) if attempt < CLAIM_PIN_ATTEMPTS => {}
                moved => break (new_host, moved?),
            }
        };
        after_tab_write(
            self,
            plan.as_ref(),
            claim_events(&new_host, moved.as_ref()),
            Assignment::Always,
        )
        .await;
        self.feature_desktop().changed.notify_waiters();
        Ok(())
    }

    /// The client a confirmed claim commits as host: the workspace's driving
    /// client as of now — a pin or claimed-tab host even while offline (the
    /// pin setter re-homes to an offline pin the same way), the resolved
    /// default otherwise — falling back to the client that executed the
    /// claim only when nothing else is known. `pin` is the workspace's pin
    /// as the claim observed it: the host is chosen from that observation,
    /// never from a second read, so the claim's write can check it.
    async fn claim_commit_host(
        &self,
        workspace_id: &WorkspaceId,
        executed_on: &ClientId,
        pin: Option<&ClientId>,
    ) -> Result<ClientId> {
        let target = match pin {
            Some(pin) => ReverseTarget::Pinned(pin.clone()),
            None => self.browser_client_target(workspace_id).await?,
        };
        let resolved = self
            .feature_reverse_dispatch()
            .and_then(|d| {
                d.connection_snapshot(workspace_id, std::slice::from_ref(&target))
                    .routes
                    .into_iter()
                    .next()
            })
            .filter(|route| route.error.is_none())
            .and_then(|route| route.client_id);
        Ok(match (target, resolved) {
            (_, Some(client_id)) => client_id,
            (ReverseTarget::Pinned(client_id) | ReverseTarget::Client(client_id), None) => {
                client_id
            }
            (ReverseTarget::Default | ReverseTarget::Preferred(_), None) => executed_on.clone(),
        })
    }

    /// Driving-client switch (REV-2 Model 10): move every claimed tab of
    /// `workspace_id` to `new_host`, publishing one `browser:tab-updated {
    /// changes: { hostClientId } }` per moved tab.
    async fn browser_tabs_migrate_claimed(
        &self,
        workspace_id: &WorkspaceId,
        new_host: &ClientId,
    ) -> Result<()> {
        let _gate = self.feature_browser_tab_gate().lock().await;
        if self.browser_client_navigation_only(new_host).await? {
            return Ok(());
        }
        let events = |moved: &Vec<(BrowserTab, Value)>| moved_events(new_host, moved);
        let plan = self.tx_event_plan().await;
        // The tabs move only while `new_host` is still the pin, read in the
        // move's transaction: a later setter, in any process, moves them to
        // its own pin, so a stale setter's move cannot land after it.
        let moved = match &plan {
            Some(plan) => {
                let build = |moved: &Vec<(BrowserTab, Value)>| Ok(plan.appendable(events(moved)));
                self.store()
                    .reassign_claimed_browser_tabs_to_pin(
                        workspace_id,
                        new_host,
                        Some(TxEvents::new(
                            &build,
                            tab_hand_off(self, plan, Assignment::Always),
                        )),
                    )
                    .await?
            }
            None => {
                self.store()
                    .reassign_claimed_browser_tabs_to_pin(workspace_id, new_host, None)
                    .await?
            }
        };
        after_tab_write(self, plan.as_ref(), events(&moved), Assignment::Always).await;
        self.feature_desktop().changed.notify_waiters();
        Ok(())
    }

    /// Daemon-side close (REV-2 Model 6, `browser.closeTab` with `force` or
    /// an offline host): tombstone the row and publish `browser:tab-closed`;
    /// the host is told to drop the id on its next `browser.syncTabs`.
    /// Returns the closed row, `None` when there was no open row.
    async fn browser_tab_force_close(&self, tab_id: &str) -> Result<Option<BrowserTab>> {
        let _gate = self.feature_browser_tab_gate().lock().await;
        let events = |closed: &Option<BrowserTab>| {
            closed
                .iter()
                .map(|tab| tab_event(BROWSER_TAB_CLOSED, &tab.host_client_id, tab, None))
                .collect::<Vec<_>>()
        };
        let plan = self.tx_event_plan().await;
        let closed = match &plan {
            Some(plan) => {
                let build = |closed: &Option<BrowserTab>| Ok(plan.appendable(events(closed)));
                self.store()
                    .close_browser_tab_with_events(
                        tab_id,
                        TxEvents::new(&build, tab_hand_off(self, plan, Assignment::Claimed)),
                    )
                    .await?
            }
            None => self.store().close_browser_tab(tab_id).await?,
        };
        after_tab_write(self, plan.as_ref(), events(&closed), Assignment::Claimed).await;
        Ok(closed)
    }

    /// `client.hello` follow-up (intent-hq/intent#8045): move the open tabs
    /// still hosted by `superseded` — earlier ids of the hello'd device, which
    /// the transport has already limited to ids the caller may act as — onto
    /// `client_id`, publishing one `browser:tab-updated { changes: {
    /// hostClientId, displayed?: null } }` per moved tab. Returns how many
    /// tabs moved.
    ///
    /// Guards, each failing closed:
    /// - **Liveness.** A superseded id with a live hello'd connection keeps
    ///   its tabs — it is still an active host. Liveness is read while holding
    ///   the tab gate and finally inside the move's write transaction, so an
    ///   old host that came online in between is never written; without a
    ///   reverse registry it is unknown, so nothing moves.
    /// - **Workspace access.** A collaborator caller moves a host only when it
    ///   may manage the browser in every workspace that host has open tabs in
    ///   (the transport has already required current host execution
    ///   authority).
    /// - **No change of who may act as the host.** Besides the
    ///   administrator, only principal `P` may hello as `P:…`. An id's
    ///   *namespace owner* is its head segment when that names a principal of
    ///   this daemon, else none (prefixes left by other backends' principals
    ///   add no one). A superseded id moves only when its namespace owner
    ///   equals `client_id`'s, so a move neither hands an administrator-only
    ///   host to a collaborator nor takes a collaborator's host away.
    async fn browser_tabs_rehome_superseded(
        &self,
        client_id: &ClientId,
        superseded: Vec<ClientId>,
    ) -> Result<usize> {
        if superseded.is_empty() {
            return Ok(0);
        }
        let Some(dispatch) = self.feature_reverse_dispatch() else {
            return Ok(0);
        };
        let mut candidates = superseded;
        let head = |id: &ClientId| id.as_str().split_once(':').map(|(h, _)| h.to_string());
        let heads: Vec<PrincipalId> = std::iter::once(client_id)
            .chain(candidates.iter())
            .filter_map(head)
            .map(PrincipalId::from_string)
            .collect();
        let principals: HashSet<String> = self
            .store()
            .get_principals(&heads)
            .await?
            .into_iter()
            .map(|p| p.id.0)
            .collect();
        let owner = |id: &ClientId| head(id).filter(|h| principals.contains(h));
        let target_owner = owner(client_id);
        candidates.retain(|id| owner(id) == target_owner);
        if candidates.is_empty() {
            return Ok(0);
        }
        let _gate = self.feature_browser_tab_gate().lock().await;
        if intent_services::feature_api::event_ops::is_collaborator_caller() {
            let mut allowed = Vec::with_capacity(candidates.len());
            'host: for host in candidates {
                for tab in self.store().list_browser_tabs_by_host(&host).await? {
                    if self
                        .require_browser_workspace(&tab.workspace_id)
                        .await
                        .is_err()
                    {
                        continue 'host;
                    }
                }
                allowed.push(host);
            }
            candidates = allowed;
        }
        // Liveness is read under the gate every host report takes, so an old
        // host that reconnected while this request waited keeps its tabs.
        candidates.retain(|id| !dispatch.client_active(id));
        if candidates.is_empty() {
            return Ok(0);
        }
        // Binding a connection does not take the gate, so an old host can come
        // online after the check above. The final check runs inside the write
        // transaction, right before the rows move. A hello reserves its id
        // before it persists its client row, and that write waits for this
        // transaction, so a host inactive here can only bind after the commit:
        // nothing speculative is committed or visible to readers.
        let still_offline = |host: &ClientId| !dispatch.client_active(host);
        let events = |moved: &Vec<(BrowserTab, Value)>| moved_events(client_id, moved);
        let plan = self.tx_event_plan().await;
        let moved = match &plan {
            Some(plan) => {
                let build = |moved: &Vec<(BrowserTab, Value)>| Ok(plan.appendable(events(moved)));
                self.store()
                    .reassign_browser_tabs_from_hosts_with_events(
                        client_id,
                        &candidates,
                        &still_offline,
                        TxEvents::new(&build, tab_hand_off(self, plan, Assignment::Claimed)),
                    )
                    .await?
            }
            None => {
                self.store()
                    .reassign_browser_tabs_from_hosts(client_id, &candidates, &still_offline)
                    .await?
            }
        };
        after_tab_write(self, plan.as_ref(), events(&moved), Assignment::Claimed).await;
        if moved.iter().any(|(tab, _)| tab.owner_agent_id.is_some()) {
            self.feature_desktop().changed.notify_waiters();
        }
        Ok(moved.len())
    }
}

/// One `listTabs` entry from a registry row: the FE's field names
/// (`tabId` / `workspaceId` / `url` / `requestedUrl?` / `title?` /
/// `ownerAgentId` (`null` when unowned) / `ownerAgentName?` / `mode` +
/// `width` / `height` when emulated / `visibility` / `displayed` — omitted
/// only while the host has never reported it) plus the registry's
/// `hostClientId` / `hostName?` / `hostConnected`.
fn registry_tab_entry(tab: &BrowserTab, presence: &HashMap<ClientId, Option<String>>) -> Value {
    let mut entry = serde_json::Map::new();
    entry.insert("tabId".into(), tab.tab_id.clone().into());
    if tab.navigation_only {
        entry.insert("navigationOnly".into(), true.into());
    }
    entry.insert("workspaceId".into(), tab.workspace_id.0.clone().into());
    entry.insert("url".into(), tab.url.clone().into());
    if let Some(requested) = &tab.requested_url {
        entry.insert("requestedUrl".into(), requested.clone().into());
    }
    if let Some(title) = &tab.title {
        entry.insert("title".into(), title.clone().into());
    }
    entry.insert("ownerAgentId".into(), json!(tab.owner_agent_id));
    if let Some(name) = &tab.owner_agent_name {
        entry.insert("ownerAgentName".into(), name.clone().into());
    }
    match tab.emulated_size {
        Some(size) => {
            entry.insert("mode".into(), "emulated".into());
            entry.insert("width".into(), size.width.into());
            entry.insert("height".into(), size.height.into());
        }
        None => {
            entry.insert("mode".into(), "native".into());
        }
    }
    entry.insert("visibility".into(), json!(tab.visibility));
    if let Some(displayed) = tab.displayed {
        entry.insert("displayed".into(), Value::Bool(displayed));
    }
    entry.insert("hostClientId".into(), tab.host_client_id.0.clone().into());
    let host = presence.get(&tab.host_client_id);
    entry.insert("hostConnected".into(), Value::Bool(host.is_some()));
    if let Some(name) = host.and_then(Option::as_deref) {
        entry.insert("hostName".into(), name.into());
    }
    Value::Object(entry)
}

/// The client-facing browser-tab registry operations, on [`Services`].
pub(crate) trait BrowserTabOpsExt {
    async fn browser_tabs_list(&self, workspace_id: WorkspaceId) -> Result<Vec<BrowserTab>>;
    async fn browser_tabs_list_hosted(&self, host: ClientId) -> Result<Vec<BrowserTab>>;
    async fn browser_tab_upsert(&self, host: ClientId, tab: BrowserTabInput) -> Result<BrowserTab>;
    async fn browser_tab_remove(&self, host: ClientId, tab_id: String) -> Result<()>;
    async fn browser_tabs_sync(
        &self,
        host: ClientId,
        tabs: Vec<BrowserTabInput>,
    ) -> Result<Vec<String>>;
}

impl BrowserTabOpsExt for Services {
    /// `browser.listTabs`: open tabs of the workspace, oldest first.
    /// A workspace guest (`guestBrowserTabs: 1`) also needs a live workspace;
    /// it sees every client's rows, as mirrors.
    async fn browser_tabs_list(&self, workspace_id: WorkspaceId) -> Result<Vec<BrowserTab>> {
        if let Some(guest) = self.browser_guest_caller().await? {
            self.require_guest_browser_member(&guest, &workspace_id)
                .await?;
        }
        self.store().list_browser_tabs(&workspace_id).await
    }

    /// `browser.listTabs { hosted: true }`: the host's open rows across
    /// workspaces, oldest first (the store's order), keeping only the
    /// workspaces the caller passes `require_member` for. The gate runs once
    /// per distinct workspace; a refused (`NotFound`) workspace's rows are
    /// omitted, any other failure aborts the read.
    async fn browser_tabs_list_hosted(&self, host: ClientId) -> Result<Vec<BrowserTab>> {
        let guest = self.browser_guest_caller().await?;
        if guest
            .as_ref()
            .is_some_and(|g| !hosted_by_principal(&host, g))
        {
            return Err(Error::Forbidden(
                "browser.listTabs: a guest lists only its own client's tabs".into(),
            ));
        }
        let rows = self.store().list_browser_tabs_by_host(&host).await?;
        let mut readable: HashMap<WorkspaceId, bool> = HashMap::new();
        for tab in &rows {
            if readable.contains_key(&tab.workspace_id) {
                continue;
            }
            let gate = match &guest {
                Some(guest) => {
                    self.require_guest_browser_member(guest, &tab.workspace_id)
                        .await
                }
                None => self.require_member(&tab.workspace_id).await,
            };
            let allowed = match gate {
                Ok(()) => true,
                Err(Error::NotFound(_)) => false,
                Err(e) => return Err(e),
            };
            readable.insert(tab.workspace_id.clone(), allowed);
        }
        Ok(rows
            .into_iter()
            .filter(|tab| readable.get(&tab.workspace_id).copied().unwrap_or(false))
            .collect())
    }

    /// `browser.upsertTab`: host-reported open / navigation / state change.
    /// Emits `browser:tab-opened` for a new row, `browser:tab-updated` with
    /// the field-wise `changes` when something differed, nothing otherwise.
    /// A report naming another `workspaceId` for a known tab is rejected by
    /// the store (`-32602`): tabs do not move between workspaces.
    async fn browser_tab_upsert(
        &self,
        host: ClientId,
        mut tab: BrowserTabInput,
    ) -> Result<BrowserTab> {
        tab.navigation_only |= self.browser_client_navigation_only(&host).await?;
        if let Some(guest) = self.require_browser_workspace(&tab.workspace_id).await? {
            guest_host_report(&host, &guest, "browser.upsertTab")?;
            limit_guest_tab(&mut tab);
        }
        let _mutation = self
            .feature_workspace_mutations()
            .enter(&tab.workspace_id)?;
        let _gate = self.feature_browser_tab_gate().lock().await;
        if let Some(existing) = self.store().get_browser_tab(&tab.tab_id).await? {
            self.require_browser_workspace(&existing.workspace_id)
                .await?;
        }
        let events = |outcome: &BrowserTabUpsertOutcome| match outcome {
            BrowserTabUpsertOutcome::Opened(tab) => {
                vec![tab_event(BROWSER_TAB_OPENED, &host, tab, None)]
            }
            BrowserTabUpsertOutcome::Updated { tab, changes } => {
                vec![tab_event(BROWSER_TAB_UPDATED, &host, tab, Some(changes))]
            }
            BrowserTabUpsertOutcome::Unchanged(_) => Vec::new(),
        };
        let plan = self.tx_event_plan().await;
        let outcome = match &plan {
            Some(plan) => {
                let build =
                    |outcome: &BrowserTabUpsertOutcome| Ok(plan.appendable(events(outcome)));
                self.store()
                    .upsert_browser_tab_with_events(
                        &host,
                        tab,
                        TxEvents::new(&build, tab_hand_off(self, plan, Assignment::Report)),
                    )
                    .await?
            }
            None => self.store().upsert_browser_tab(&host, tab).await?,
        };
        self.park_write_step("browser_tab_upsert").await;
        after_tab_write(self, plan.as_ref(), events(&outcome), Assignment::Report).await;
        Ok(outcome.tab().clone())
    }

    /// `browser.removeTab`: host-reported close. Emits `browser:tab-closed`
    /// when an open row was deleted; unknown ids are a silent no-op.
    async fn browser_tab_remove(&self, host: ClientId, tab_id: String) -> Result<()> {
        if let Some(guest) = self.browser_guest_caller().await? {
            guest_host_report(&host, &guest, "browser.removeTab")?;
        }
        if let Some(tab) = self.store().get_browser_tab(&tab_id).await? {
            self.require_browser_workspace(&tab.workspace_id).await?;
        }
        let _gate = self.feature_browser_tab_gate().lock().await;
        let events = |removed: &Option<BrowserTab>| {
            removed
                .iter()
                .map(|tab| tab_event(BROWSER_TAB_CLOSED, &host, tab, None))
                .collect::<Vec<_>>()
        };
        let plan = self.tx_event_plan().await;
        let removed = match &plan {
            Some(plan) => {
                let build = |removed: &Option<BrowserTab>| Ok(plan.appendable(events(removed)));
                self.store()
                    .remove_browser_tab_with_events(
                        &host,
                        &tab_id,
                        TxEvents::new(&build, tab_hand_off(self, plan, Assignment::Report)),
                    )
                    .await?
            }
            None => self.store().remove_browser_tab(&host, &tab_id).await?,
        };
        after_tab_write(self, plan.as_ref(), events(&removed), Assignment::Report).await;
        self.feature_desktop().changed.notify_waiters();
        Ok(())
    }

    /// `browser.syncTabs`: reconcile the host's full snapshot (REV-2 Model 6),
    /// emitting one event per created / changed / closed row, and return the
    /// ids the host must drop. A snapshot row naming another `workspaceId`
    /// for a known tab rejects the whole snapshot (`-32602`, nothing written).
    async fn browser_tabs_sync(
        &self,
        host: ClientId,
        mut tabs: Vec<BrowserTabInput>,
    ) -> Result<Vec<String>> {
        if self.browser_client_navigation_only(&host).await? {
            for tab in &mut tabs {
                tab.navigation_only = true;
            }
        }
        // A guest's snapshot keeps only rows of workspaces it may use now; the
        // rest go back as `drop` without a write, and the reconcile below then
        // purges the guest's own rows there. Other clients' rows are never in
        // the guest's host scope, so the store cannot drop them.
        let mut refused = Vec::new();
        if let Some(guest) = self.browser_guest_caller().await? {
            guest_host_report(&host, &guest, "browser.syncTabs")?;
            let mut allowed: HashMap<WorkspaceId, bool> = HashMap::new();
            let mut kept = Vec::with_capacity(tabs.len());
            for mut tab in tabs {
                let ok = if let Some(ok) = allowed.get(&tab.workspace_id) {
                    *ok
                } else {
                    let ok = match self
                        .require_guest_browser_member(&guest, &tab.workspace_id)
                        .await
                    {
                        Ok(()) => true,
                        Err(Error::NotFound(_)) => false,
                        Err(e) => return Err(e),
                    };
                    allowed.insert(tab.workspace_id.clone(), ok);
                    ok
                };
                if ok {
                    limit_guest_tab(&mut tab);
                    kept.push(tab);
                } else {
                    refused.push(tab.tab_id);
                }
            }
            tabs = kept;
        }
        for tab in &tabs {
            self.require_browser_workspace(&tab.workspace_id).await?;
        }
        let _mutations = tabs
            .iter()
            .map(|tab| self.feature_workspace_mutations().enter(&tab.workspace_id))
            .collect::<Result<Vec<_>>>()?;
        let _gate = self.feature_browser_tab_gate().lock().await;
        for tab in &tabs {
            if let Some(existing) = self.store().get_browser_tab(&tab.tab_id).await? {
                self.require_browser_workspace(&existing.workspace_id)
                    .await?;
            }
        }
        let events = |result: &BrowserTabSyncResult| {
            let opened = result
                .opened
                .iter()
                .map(|tab| tab_event(BROWSER_TAB_OPENED, &host, tab, None));
            let updated = result
                .updated
                .iter()
                .map(|(tab, changes)| tab_event(BROWSER_TAB_UPDATED, &host, tab, Some(changes)));
            let closed = result
                .closed
                .iter()
                .map(|tab| tab_event(BROWSER_TAB_CLOSED, &host, tab, None));
            opened.chain(updated).chain(closed).collect::<Vec<_>>()
        };
        let plan = self.tx_event_plan().await;
        let result = match &plan {
            Some(plan) => {
                let build = |result: &BrowserTabSyncResult| Ok(plan.appendable(events(result)));
                self.store()
                    .sync_browser_tabs_with_events(
                        &host,
                        tabs,
                        TxEvents::new(&build, tab_hand_off(self, plan, Assignment::Report)),
                    )
                    .await?
            }
            None => self.store().sync_browser_tabs(&host, tabs).await?,
        };
        after_tab_write(self, plan.as_ref(), events(&result), Assignment::Report).await;
        let mut drop = result.drop;
        for tab_id in refused {
            if !drop.contains(&tab_id) {
                drop.push(tab_id);
            }
        }
        Ok(drop)
    }
}

/// Whether `host` is a client of `principal`: a non-administrator's
/// `clientId` is always scoped `<principalId>:` by `client.hello`.
pub(crate) fn hosted_by_principal(host: &ClientId, principal: &PrincipalId) -> bool {
    host.0
        .strip_prefix(principal.as_str())
        .is_some_and(|rest| rest.starts_with(':'))
}

/// A guest reports only as one of its own clients (the transport passes the
/// connection's hello'd id; this is the service-side backstop).
fn guest_host_report(host: &ClientId, guest: &PrincipalId, method: &str) -> Result<()> {
    if hosted_by_principal(host, guest) {
        Ok(())
    } else {
        Err(Error::Forbidden(format!(
            "{method}: a guest reports only its own client's tabs"
        )))
    }
}

/// A guest's tab is native navigation only: it never gains automation, never
/// migrates to another client and is never claimed by an agent, so agents
/// never drive a browser through a guest.
fn limit_guest_tab(tab: &mut BrowserTabInput) {
    tab.navigation_only = true;
    tab.owner_agent_id = None;
    tab.owner_agent_name = None;
}

/// When a tab write's event bumps its workspace's desktop assignment
/// generation (so a pending desktop request made for the old driving
/// client goes stale).
#[derive(Clone, Copy)]
enum Assignment {
    /// A host report: a claimed tab opened or closed, or an update that
    /// changed the owner or host.
    Report,
    /// A daemon-side close or re-home: only a claimed tab's.
    Claimed,
    /// A claim or a claimed-tab migration: every event.
    Always,
}

impl Assignment {
    fn moves(self, event_type: &str, data: &Value) -> bool {
        let claimed = !data["tab"]["ownerAgentId"].is_null();
        match self {
            Self::Always => true,
            Self::Report if event_type == BROWSER_TAB_UPDATED => {
                let changes = &data["changes"];
                changes.get("ownerAgentId").is_some() || changes.get("hostClientId").is_some()
            }
            Self::Claimed | Self::Report => claimed,
        }
    }
}

/// The after-commit hand-off of a tab write's events: bump the desktop
/// assignment of each workspace an event moves (`assignment`), then put
/// the events on the bus, so a subscriber reacting to an event reads the
/// new assignment.
fn tab_hand_off(
    svc: &Services,
    plan: &TxEventPlan,
    assignment: Assignment,
) -> std::sync::Arc<dyn intent_store::CommittedEvents> {
    let desktop = svc.feature_desktop_handle();
    plan.hand_off_after(move |events| {
        let mut bumped: Vec<&WorkspaceId> = Vec::new();
        for (event, _) in events {
            if assignment.moves(&event.event_type, &event.data)
                && !bumped.contains(&&event.workspace_id)
            {
                desktop.assignment_changed(&event.workspace_id);
                bumped.push(&event.workspace_id);
            }
        }
    })
}

/// The part of a tab write's events its transaction did not append (all of
/// them without a `plan`): bump the assignments they move, as the hand-off
/// does, then publish them.
async fn after_tab_write(
    svc: &Services,
    plan: Option<&TxEventPlan>,
    events: Vec<NewEvent>,
    assignment: Assignment,
) {
    let rest: Vec<NewEvent> = events
        .into_iter()
        .filter(|event| plan.is_none() || EventBus::routes_specially(event))
        .collect();
    let mut bumped: Vec<WorkspaceId> = Vec::new();
    for event in &rest {
        if assignment.moves(&event.event_type, &event.data) && !bumped.contains(&event.workspace_id)
        {
            svc.feature_desktop()
                .assignment_changed(&event.workspace_id);
            bumped.push(event.workspace_id.clone());
        }
    }
    svc.publish_after_write(plan, rest).await;
}

/// The `browser:tab-updated` of a claim that moved a tab to `host`.
fn claim_events(host: &ClientId, moved: Option<&(BrowserTab, Value)>) -> Vec<NewEvent> {
    moved
        .iter()
        .map(|(tab, changes)| tab_event(BROWSER_TAB_UPDATED, host, tab, Some(changes)))
        .collect()
}

/// One `browser:tab-updated` per re-homed tab, attributed to `host`.
fn moved_events(host: &ClientId, moved: &[(BrowserTab, Value)]) -> Vec<NewEvent> {
    moved
        .iter()
        .map(|(tab, changes)| tab_event(BROWSER_TAB_UPDATED, host, tab, Some(changes)))
        .collect()
}

/// Build a workspace-scoped `browser:tab-*` change event with the
/// self-sufficient `{ tab, changes? }` payload. The actor is the reporting
/// host — `{ type: "user", id: <clientId> }` — since the host client reports
/// on behalf of whoever drives the tab and is the origin every consumer needs
/// to distinguish hosts by.
fn tab_event(
    event_type: &str,
    host: &ClientId,
    tab: &BrowserTab,
    changes: Option<&serde_json::Value>,
) -> NewEvent {
    let mut data = serde_json::json!({ "tab": tab });
    if let Some(changes) = changes {
        data["changes"] = changes.clone();
    }
    NewEvent {
        workspace_id: tab.workspace_id.clone(),
        timestamp: now_iso(),
        event_type: event_type.to_string(),
        actor: EventActor {
            actor_type: ActorType::User,
            id: Some(host.0.clone()),
            ..EventActor::default()
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod browser_exec_reverse_tests;

#[cfg(test)]
mod browser_client_pin_tests;

#[cfg(test)]
mod browser_routing_tests;

#[cfg(test)]
mod browser_routing_fixture_tests;

#[cfg(test)]
mod browser_clients_tests;

/// Refuse an entire batch before any client sees it, preserving request arity.
pub(crate) fn navigation_failure(actions: &[Value], code: &str, message: &str) -> Value {
    let failure = json!({"action": actions[0]["action"], "success": false, "errorCode": code, "error": message});
    if actions.len() == 1 {
        failure
    } else {
        json!({"success": false, "results": [failure], "error": message})
    }
}

#[cfg(test)]
mod native_navigation_tests;
