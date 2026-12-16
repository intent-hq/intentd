//! Cluster-wide reverse-dispatch bridge traits and remote candidate selection
//! (router phase 2 / P4).
//!
//! This module is dependency-free (no Postgres, no mTLS, no `intentd-server`)
//! so desktop `intentd` never links any server forwarding machinery. In
//! `intentd-server`, when `INTENTD_SERVER_FORWARDING=1`, a concrete
//! [`ClusterReverseBridge`] backed by Postgres `desktop_connection` and
//! `/internal/forward` is installed on [`super::PrimaryReverseRegistry`].

use std::collections::HashSet;
use std::time::Duration;

use intent_core::desktop::{DesktopConnection, DesktopError, DesktopResult};
use intent_core::{
    BoxFuture, ClientId, HostRole, PrincipalId, ReverseDispatchError, ReverseTarget, WorkspaceId,
};
use serde_json::Value;

use super::ReverseError;

/// Snapshot of one live local desktop connection published to the cluster
/// `desktop_connection` registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalDesktopEntry {
    pub connection_epoch: String,
    pub client_id: ClientId,
    pub principal_id: PrincipalId,
    pub host_role: HostRole,
    pub device_name: Option<String>,
    pub capabilities: Value,
    pub hello_seq: u64,
    pub connected_at: String,
}

/// One live desktop connection hosted by another `intentd-server` process,
/// read from the cluster `desktop_connection` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteDesktopEntry {
    pub connection_epoch: String,
    pub client_id: ClientId,
    pub principal_id: PrincipalId,
    pub host_role: HostRole,
    pub instance_id: String,
    pub device_name: Option<String>,
    pub capabilities: Value,
    pub hello_seq: u64,
    pub connected_at: String,
}

impl RemoteDesktopEntry {
    #[must_use]
    pub fn is_administrator(&self) -> bool {
        self.host_role == HostRole::Owner
    }

    #[must_use]
    pub fn may_host_browser(&self) -> bool {
        matches!(self.host_role, HostRole::Owner | HostRole::Member)
    }

    #[must_use]
    pub fn browser_exec(&self) -> bool {
        self.capabilities
            .get("browserExec")
            .and_then(Value::as_bool)
            == Some(true)
    }

    #[must_use]
    pub fn browser_navigation(&self) -> bool {
        self.capabilities.get("browserNavigation") == Some(&Value::Bool(true))
    }

    #[must_use]
    pub fn desktop_control(&self) -> bool {
        self.capabilities
            .get("desktopControl")
            .and_then(Value::as_u64)
            == Some(1)
    }

    #[must_use]
    pub fn backend_relay(&self) -> bool {
        match self.capabilities.get("backendRelay") {
            Some(Value::Bool(b)) => *b,
            Some(Value::Number(n)) => n.as_u64().is_some_and(|v| v >= 1),
            _ => false,
        }
    }

    #[must_use]
    pub fn is_eligible(&self) -> bool {
        self.may_host_browser() && self.browser_exec()
    }

    #[must_use]
    pub fn navigation_eligible(&self) -> bool {
        self.may_host_browser() && (self.browser_exec() || self.browser_navigation())
    }

    #[must_use]
    pub fn has_client(&self, client_id: &ClientId) -> bool {
        &self.client_id == client_id
    }
}

/// Error returned by a remote reverse call over `/internal/forward`.
#[derive(Debug, Clone)]
pub enum RemoteReverseError {
    /// The target `(connection_epoch, client_id)` is no longer live on the
    /// receiving process (stale `desktop_connection` row) or the target
    /// process is gone/unreachable. The holder skips this candidate and falls
    /// back to the next live candidate.
    TargetGone,
    /// The receiving process or target desktop returned a reverse RPC error
    /// (e.g. `-32003` forbidden, client error, or timeout).
    Reverse(ReverseError),
}

/// Server-only cluster bridge installed on [`super::PrimaryReverseRegistry`]
/// when `INTENTD_SERVER_FORWARDING=1`.
pub trait ClusterReverseBridge: Send + Sync {
    /// Notify the bridge that a local connection bound or updated its identity.
    fn on_local_bound(&self, entry: LocalDesktopEntry);

    /// Notify the bridge that a local connection closed, unbound, or rotated
    /// its `connection_epoch`.
    fn on_local_removed(&self, connection_epoch: String);

    /// Synchronous snapshot of cached live remote desktop connections (excluding
    /// this process's own `instance_id`).
    fn cached_remote_entries(&self) -> Vec<RemoteDesktopEntry>;

    /// Async fresh query of live remote desktop connections from the cluster
    /// store (also updates the sync cache).
    fn fetch_remote_entries(&self) -> BoxFuture<'_, Vec<RemoteDesktopEntry>>;

    /// Dispatch a reverse RPC to `target` over `/internal/forward`.
    fn dispatch_remote<'a>(
        &'a self,
        target: &'a RemoteDesktopEntry,
        method: &'a str,
        params: Value,
        timeout: Duration,
    ) -> BoxFuture<'a, Result<Value, RemoteReverseError>>;
}

/// Select ordered remote candidates matching `target` and `allowed`.
///
/// Entries are assumed to arrive in registration order (`connected_at ASC,
/// hello_seq ASC`). Within each logical client, newest `hello_seq` is tried
/// first so a stale older socket is skipped; across clients, `Preferred`
/// respects preference order and `Default` respects oldest live client first.
#[must_use]
pub(crate) fn select_remote_candidates(
    entries: &[RemoteDesktopEntry],
    target: &ReverseTarget,
    allowed: impl Fn(&RemoteDesktopEntry) -> bool,
) -> Vec<RemoteDesktopEntry> {
    let mut out = Vec::new();
    let mut seen_epochs = HashSet::new();

    let push_client_newest_first =
        |client_id: &ClientId, out: &mut Vec<RemoteDesktopEntry>, seen: &mut HashSet<String>| {
            let mut matching: Vec<&RemoteDesktopEntry> = entries
                .iter()
                .filter(|e| e.has_client(client_id) && allowed(e))
                .collect();
            matching.sort_by_key(|b| std::cmp::Reverse(b.hello_seq));
            for entry in matching {
                if seen.insert(entry.connection_epoch.clone()) {
                    out.push(entry.clone());
                }
            }
        };

    match target {
        ReverseTarget::Preferred(clients) => {
            for client_id in clients {
                push_client_newest_first(client_id, &mut out, &mut seen_epochs);
            }
            for fallback in select_remote_candidates(entries, &ReverseTarget::Default, allowed) {
                if seen_epochs.insert(fallback.connection_epoch.clone()) {
                    out.push(fallback);
                }
            }
        }
        ReverseTarget::Default => {
            let mut client_order: Vec<ClientId> = Vec::new();
            let mut seen_clients = HashSet::new();
            for entry in entries {
                if allowed(entry) && seen_clients.insert(entry.client_id.clone()) {
                    client_order.push(entry.client_id.clone());
                }
            }
            for client_id in &client_order {
                push_client_newest_first(client_id, &mut out, &mut seen_epochs);
            }
        }
        ReverseTarget::Client(client_id) | ReverseTarget::Pinned(client_id) => {
            push_client_newest_first(client_id, &mut out, &mut seen_epochs);
        }
    }

    out
}

/// Ordered remote candidates for a navigation-only `browser.exec` batch,
/// preferring automation-capable desktops for `Default` just like
/// `resolve_navigation_entry`.
#[must_use]
pub(crate) fn select_remote_navigation_candidates(
    entries: &[RemoteDesktopEntry],
    target: &ReverseTarget,
    workspace_id: &WorkspaceId,
) -> Vec<RemoteDesktopEntry> {
    let member_scope = !workspace_id.as_str().is_empty() && !workspace_id.is_chief();
    let in_scope = |e: &RemoteDesktopEntry| member_scope || e.is_administrator();
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    if matches!(target, ReverseTarget::Default) {
        for entry in select_remote_candidates(entries, target, |e| e.is_eligible() && in_scope(e)) {
            if seen.insert(entry.connection_epoch.clone()) {
                out.push(entry);
            }
        }
    }
    for entry in
        select_remote_candidates(entries, target, |e| e.navigation_eligible() && in_scope(e))
    {
        if seen.insert(entry.connection_epoch.clone()) {
            out.push(entry);
        }
    }
    out
}

/// Offline error matching `resolve_entry_capability` when no remote candidate
/// succeeded.
#[must_use]
pub(crate) fn remote_offline_error(
    entries: &[RemoteDesktopEntry],
    target: &ReverseTarget,
) -> ReverseDispatchError {
    match target {
        ReverseTarget::Default | ReverseTarget::Preferred(_) => ReverseDispatchError::NoClient,
        ReverseTarget::Client(client_id) | ReverseTarget::Pinned(client_id) => {
            let name = entries
                .iter()
                .filter(|e| e.has_client(client_id))
                .max_by_key(|e| e.hello_seq)
                .and_then(|e| e.device_name.clone());
            ReverseDispatchError::ClientOffline {
                client_id: client_id.clone(),
                name,
                pinned: matches!(target, ReverseTarget::Pinned(_)),
            }
        }
    }
}

/// Resolve a remote `DesktopConnection` for `desktop.control`.
///
/// Non-admin members are never eligible for remote `desktop.control`.
pub(crate) fn desktop_resolve_remote(
    entries: &[RemoteDesktopEntry],
    target: &ReverseTarget,
    principal: &PrincipalId,
) -> DesktopResult<DesktopConnection> {
    let candidates =
        select_remote_candidates(entries, target, |e| e.is_administrator() && e.is_eligible());
    let Some(entry) = candidates.into_iter().next() else {
        let connected = match target {
            ReverseTarget::Client(id) | ReverseTarget::Pinned(id) => entries
                .iter()
                .any(|e| e.has_client(id) && e.is_administrator()),
            ReverseTarget::Default | ReverseTarget::Preferred(_) => false,
        };
        return if connected {
            Err(DesktopError::new(
                "desktop-unsupported",
                "Workspace primary does not support desktop control",
            ))
        } else {
            Err(DesktopError::new(
                "desktop-offline",
                "Workspace primary desktop is offline",
            ))
        };
    };
    if !entry.desktop_control() {
        return Err(DesktopError::new(
            "desktop-unsupported",
            "Workspace primary does not support desktop control",
        ));
    }
    if &entry.principal_id != principal {
        return Err(DesktopError::new(
            "forbidden",
            "Primary desktop belongs to another principal",
        ));
    }
    Ok(DesktopConnection {
        client_id: entry.client_id,
        principal_id: entry.principal_id,
        connection_epoch: entry.connection_epoch,
    })
}

/// Remote desktop-control candidates for `principal`, deduped by `client_id`
/// (newest `hello_seq` wins), excluding `seen` local clients.
#[must_use]
pub(crate) fn desktop_candidates_remote(
    entries: &[RemoteDesktopEntry],
    principal: &PrincipalId,
    seen: &mut HashSet<ClientId>,
) -> Vec<DesktopConnection> {
    let mut matching: Vec<&RemoteDesktopEntry> = entries
        .iter()
        .filter(|e| {
            e.is_administrator()
                && e.is_eligible()
                && e.desktop_control()
                && &e.principal_id == principal
        })
        .collect();
    matching.sort_by_key(|b| std::cmp::Reverse(b.hello_seq));
    matching
        .into_iter()
        .filter_map(|e| {
            if !seen.insert(e.client_id.clone()) {
                return None;
            }
            Some(DesktopConnection {
                client_id: e.client_id.clone(),
                principal_id: e.principal_id.clone(),
                connection_epoch: e.connection_epoch.clone(),
            })
        })
        .collect()
}
