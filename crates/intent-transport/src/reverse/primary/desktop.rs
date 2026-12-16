//! Desktop routing pins one authenticated connection incarnation, not a hello ID.
use super::super::cluster::{
    desktop_candidates_remote, desktop_resolve_remote, RemoteReverseError,
};
use super::{resolve_entry, PrimaryReverseRegistry};
use intent_core::desktop::{DesktopConnection, DesktopError, DesktopResult};
use intent_core::{PrincipalId, ReverseTarget};
use serde_json::Value;
use std::time::Duration;

pub(super) fn candidates(
    registry: &PrimaryReverseRegistry,
    principal: &PrincipalId,
) -> Vec<DesktopConnection> {
    let mut seen = std::collections::HashSet::new();
    let mut out: Vec<DesktopConnection> = {
        let state = registry.inner.lock();
        state
            .entries
            .iter()
            .rev()
            .filter_map(|entry| {
                let device = entry.device.as_ref()?;
                if !entry.is_eligible()
                    || &device.principal_id != principal
                    || entry.identity.as_ref()?.capabilities["desktopControl"].as_u64() != Some(1)
                    || !seen.insert(device.identity.client_id.clone())
                {
                    return None;
                }
                Some(DesktopConnection {
                    client_id: device.identity.client_id.clone(),
                    principal_id: principal.clone(),
                    connection_epoch: entry.desktop_epoch.clone(),
                })
            })
            .collect()
    };
    if let Some(bridge) = registry.inner.cluster_bridge() {
        let remote = bridge.cached_remote_entries();
        out.extend(desktop_candidates_remote(&remote, principal, &mut seen));
    }
    out
}

pub(super) fn resolve(
    registry: &PrimaryReverseRegistry,
    target: &ReverseTarget,
    principal: &PrincipalId,
) -> DesktopResult<DesktopConnection> {
    if let ReverseTarget::Preferred(clients) = target {
        if let Some(bridge) = registry.inner.cluster_bridge() {
            let remote = bridge.cached_remote_entries();
            for client_id in clients {
                let single = ReverseTarget::Client(client_id.clone());
                match resolve(registry, &single, principal) {
                    Ok(conn) => return Ok(conn),
                    Err(err) if err.code == "desktop-offline" => {}
                    Err(err) => return Err(err),
                }
                match desktop_resolve_remote(&remote, &single, principal) {
                    Ok(conn) => return Ok(conn),
                    Err(err) if err.code == "desktop-offline" => {}
                    Err(err) => return Err(err),
                }
            }
            return resolve(registry, &ReverseTarget::Default, principal);
        }
    }
    let local_result = {
        let state = registry.inner.lock();
        let entry = resolve_entry(&state.entries, target).map_err(|_| {
            // A named client that is connected, and allowed to host browser
            // work, but cannot execute (a web tab) is incapable, not offline.
            // A connection without that authority keeps the old answer:
            // capability is not permission (desktop.md).
            let connected = match target {
                ReverseTarget::Client(id) | ReverseTarget::Pinned(id) => state
                    .entries
                    .iter()
                    .any(|entry| entry.has_client(id) && entry.channel.may_host_browser()),
                ReverseTarget::Default | ReverseTarget::Preferred(_) => false,
            };
            if connected {
                DesktopError::new(
                    "desktop-unsupported",
                    "Workspace primary does not support desktop control",
                )
            } else {
                DesktopError::new("desktop-offline", "Workspace primary desktop is offline")
            }
        });
        entry.and_then(|entry| {
            if entry
                .identity
                .as_ref()
                .is_none_or(|id| id.capabilities["desktopControl"].as_u64() != Some(1))
            {
                return Err(DesktopError::new(
                    "desktop-unsupported",
                    "Workspace primary does not support desktop control",
                ));
            }
            let device = entry
                .device
                .as_ref()
                .filter(|d| &d.principal_id == principal)
                .ok_or_else(|| {
                    DesktopError::new("forbidden", "Primary desktop belongs to another principal")
                })?;
            Ok(DesktopConnection {
                client_id: device.identity.client_id.clone(),
                principal_id: principal.clone(),
                connection_epoch: entry.desktop_epoch.clone(),
            })
        })
    };
    match local_result {
        Ok(conn) => Ok(conn),
        Err(err) if err.code == "desktop-offline" => {
            if let Some(bridge) = registry.inner.cluster_bridge() {
                let remote = bridge.cached_remote_entries();
                return desktop_resolve_remote(&remote, target, principal);
            }
            Err(err)
        }
        Err(err) => Err(err),
    }
}

fn map_desktop_reverse_error(error: crate::reverse::ReverseError, executing: bool) -> DesktopError {
    let mut failure: DesktopError = error
        .data
        .and_then(|data| serde_json::from_value(data).ok())
        .map_or_else(
            || DesktopError::new("desktop-outcome-unknown", error.message),
            DesktopError::sanitized,
        );
    // A lost reply cannot establish whether submitted input ran. Keep
    // explicit native classifications, but never default an uncertain
    // execute outcome to the agent boundary's pre-execution status.
    if failure.execution.is_none() {
        failure.execution = Some(if executing { "unknown" } else { "not_started" }.into());
    }
    failure
}

pub(super) async fn dispatch(
    registry: &PrimaryReverseRegistry,
    connection: DesktopConnection,
    params: Value,
) -> DesktopResult<Value> {
    let local_channel = {
        let state = registry.inner.lock();
        state
            .entries
            .iter()
            .find(|entry| {
                entry.desktop_epoch == connection.connection_epoch
                    && entry.is_eligible()
                    && entry
                        .identity
                        .as_ref()
                        .is_some_and(|id| id.capabilities["desktopControl"].as_u64() == Some(1))
                    && entry.device.as_ref().is_some_and(|d| {
                        d.principal_id == connection.principal_id
                            && d.identity.client_id == connection.client_id
                    })
            })
            .map(|entry| entry.channel.clone())
    };
    let executing = matches!(
        params["operation"].as_str(),
        Some("execute" | "executeCommand")
    );
    let timeout = if params["operation"] == "executeCommand" {
        let ttl_ms = params["ttlMs"]
            .as_u64()
            .map_or(10_000, |ms| ms.clamp(1_000, 30_000));
        Duration::from_millis(ttl_ms)
    } else {
        Duration::from_secs(10)
    };
    if let Some(channel) = local_channel {
        if params["connectionEpoch"].as_str() != Some(connection.connection_epoch.as_str())
            || params["principalId"].as_str() != Some(connection.principal_id.as_str())
        {
            return Err(DesktopError::new(
                "forbidden",
                "Desktop dispatch binding mismatch",
            ));
        }
        return channel
            .request("desktop.control", params, timeout)
            .await
            .map_err(|error| map_desktop_reverse_error(error, executing));
    }

    if let Some(bridge) = registry.inner.cluster_bridge() {
        let remote = bridge.fetch_remote_entries().await;
        if let Some(target) = remote.into_iter().find(|entry| {
            entry.connection_epoch == connection.connection_epoch
                && entry.client_id == connection.client_id
                && entry.principal_id == connection.principal_id
                && entry.is_administrator()
                && entry.is_eligible()
                && entry.desktop_control()
        }) {
            if params["connectionEpoch"].as_str() != Some(connection.connection_epoch.as_str())
                || params["principalId"].as_str() != Some(connection.principal_id.as_str())
            {
                return Err(DesktopError::new(
                    "forbidden",
                    "Desktop dispatch binding mismatch",
                ));
            }
            return bridge
                .dispatch_remote(&target, "desktop.control", params, timeout)
                .await
                .map_err(|err| match err {
                    RemoteReverseError::TargetGone => {
                        DesktopError::new("desktop-offline", "Bound desktop connection has ended")
                    }
                    RemoteReverseError::Reverse(error) => {
                        map_desktop_reverse_error(error, executing)
                    }
                });
        }
    }

    Err(DesktopError::new(
        "desktop-offline",
        "Bound desktop connection has ended",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reverse::{ReverseChannel, ReverseClientIdentity, ReverseTransport};
    use intent_core::{AgentReverseDispatch, ClientHostInfo, ClientId};
    use serde_json::json;
    use tokio::sync::mpsc;

    #[test]
    fn primary_is_selected_before_capability_and_principal_checks() {
        let registry = PrimaryReverseRegistry::new();
        let first = registry.register(
            ReverseChannel::new(mpsc::channel(4).0),
            ReverseTransport::Wss,
        );
        let second = registry.register(
            ReverseChannel::new(mpsc::channel(4).0),
            ReverseTransport::Wss,
        );
        let principal = PrincipalId::from("owner");
        let identity = |id: &str, desktop| ReverseClientIdentity {
            client_id: ClientId::from(id),
            name: None,
            capabilities: json!({"browserExec":true,"desktopControl":desktop}),
            host: ClientHostInfo::default(),
        };
        first.bind_device(identity("first", 0), principal.clone());
        first.bind_hello(identity("first", 0));
        second.bind_device(identity("second", 1), principal.clone());
        second.bind_hello(identity("second", 1));
        assert_eq!(
            registry
                .desktop_resolve(&ReverseTarget::Default, &principal)
                .unwrap_err()
                .code,
            "desktop-unsupported"
        );
        assert_eq!(
            registry
                .desktop_resolve(
                    &ReverseTarget::Pinned(ClientId::from("missing")),
                    &principal
                )
                .unwrap_err()
                .code,
            "desktop-offline"
        );
        assert_eq!(
            registry
                .desktop_resolve(
                    &ReverseTarget::Client(ClientId::from("second")),
                    &PrincipalId::from("foreign")
                )
                .unwrap_err()
                .code,
            "forbidden"
        );
    }

    /// A connected client that cannot execute (a web tab: no `browserExec`,
    /// no `desktopControl`) is incapable, not offline (desktop.md: offline
    /// is `desktop-offline`, incapable is `desktop-unsupported`). The web
    /// app asks `desktop.getState` for its own connection, which the
    /// orchestrator answered `desktop-offline` on every workspace open.
    #[test]
    fn a_connected_client_without_execution_is_unsupported_not_offline() {
        let registry = PrimaryReverseRegistry::new();
        let web = registry.register(
            ReverseChannel::new(mpsc::channel(4).0),
            ReverseTransport::Wss,
        );
        let principal = PrincipalId::from("owner");
        let identity = ReverseClientIdentity {
            client_id: ClientId::from("web"),
            name: None,
            capabilities: json!({}),
            host: ClientHostInfo::default(),
        };
        web.bind_device(identity.clone(), principal.clone());
        web.bind_hello(identity);
        for target in [
            ReverseTarget::Client(ClientId::from("web")),
            ReverseTarget::Pinned(ClientId::from("web")),
        ] {
            assert_eq!(
                registry
                    .desktop_resolve(&target, &principal)
                    .unwrap_err()
                    .code,
                "desktop-unsupported",
                "{target:?}"
            );
        }
        // Without the authority to host browser work the answer stays
        // offline: capability is not permission.
        let guest = registry.register(
            ReverseChannel::new(mpsc::channel(4).0).with_administrator(false),
            ReverseTransport::Wss,
        );
        let guest_identity = ReverseClientIdentity {
            client_id: ClientId::from("guest"),
            name: None,
            capabilities: json!({"browserExec":true,"desktopControl":1}),
            host: ClientHostInfo::default(),
        };
        guest.bind_device(guest_identity.clone(), principal.clone());
        guest.bind_hello(guest_identity);
        assert_eq!(
            registry
                .desktop_resolve(&ReverseTarget::Client(ClientId::from("guest")), &principal)
                .unwrap_err()
                .code,
            "desktop-offline"
        );
        drop(web);
        assert_eq!(
            registry
                .desktop_resolve(&ReverseTarget::Client(ClientId::from("web")), &principal)
                .unwrap_err()
                .code,
            "desktop-offline",
            "gone is offline"
        );
    }

    /// intent-hq/intent#7902: `Default` resolves the first-connected client
    /// through its newest connection, so a stale older socket of the same
    /// desktop is not the desktop-control target either.
    #[test]
    fn default_resolves_the_newest_connection_of_the_first_client() {
        let registry = PrimaryReverseRegistry::new();
        let principal = PrincipalId::from("owner");
        let identity = |id: &str| ReverseClientIdentity {
            client_id: ClientId::from(id),
            name: None,
            capabilities: json!({"browserExec":true,"desktopControl":1}),
            host: ClientHostInfo::default(),
        };
        let mut guards = Vec::new();
        for id in ["x", "y", "x"] {
            let guard = registry.register(
                ReverseChannel::new(mpsc::channel(4).0),
                ReverseTransport::Uds,
            );
            guard.bind_device(identity(id), principal.clone());
            guard.bind_hello(identity(id));
            guards.push(guard);
        }
        let default = registry
            .desktop_resolve(&ReverseTarget::Default, &principal)
            .unwrap();
        let newest = registry
            .desktop_resolve(&ReverseTarget::Client(ClientId::from("x")), &principal)
            .unwrap();
        assert_eq!(default.client_id.as_str(), "x");
        assert_eq!(default.connection_epoch, newest.connection_epoch);
    }

    #[tokio::test]
    async fn reconnect_and_rehello_never_reuse_incarnation() {
        let registry = PrimaryReverseRegistry::new();
        let (tx, mut rx) = mpsc::channel(4);
        let guard = registry.register(ReverseChannel::new(tx), ReverseTransport::Wss);
        let principal = PrincipalId::from("owner");
        let identity = ReverseClientIdentity {
            client_id: ClientId::from("client"),
            name: None,
            capabilities: json!({"browserExec":true,"desktopControl":1}),
            host: ClientHostInfo::default(),
        };
        guard.bind_device(identity.clone(), principal.clone());
        guard.bind_hello(identity.clone());
        let old = registry
            .desktop_resolve(&ReverseTarget::Default, &principal)
            .unwrap();
        guard.bind_device(identity.clone(), principal.clone());
        guard.bind_hello(identity);
        let new = registry
            .desktop_resolve(&ReverseTarget::Default, &principal)
            .unwrap();
        assert_ne!(old.connection_epoch, new.connection_epoch);
        assert_eq!(
            registry
                .desktop_dispatch(old, json!({}))
                .await
                .unwrap_err()
                .code,
            "desktop-offline"
        );
        assert!(rx.try_recv().is_err());
        drop(guard);
        assert_eq!(
            registry
                .desktop_dispatch(new, json!({}))
                .await
                .unwrap_err()
                .code,
            "desktop-offline"
        );
        assert!(rx.try_recv().is_err());
    }
}
