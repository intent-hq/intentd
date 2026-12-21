//! Terminal targets on an orchestrator (nodes.md "Terminal targets"): where
//! `terminal.create` opens a terminal, and the rows `terminal.targets`
//! lists for the app's picker.

use serde::{Deserialize, Serialize};

/// `terminal.create`'s `target`. Omitted means [`Self::Home`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum TerminalTargetRequest {
    /// The workspace's home checkout.
    Home,
    /// An existing sandbox: the remote agent's checkout on its machine.
    #[serde(rename_all = "camelCase")]
    Agent { remote_agent_id: String },
    /// A machine: the home checkout when it is the home, else the machine
    /// user's home directory.
    #[serde(rename_all = "camelCase")]
    Machine { node_id: String },
}

/// What a [`TerminalTarget`] row names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TerminalTargetKind {
    Home,
    Agent,
    Machine,
}

/// Why a [`TerminalTarget`] cannot open a terminal now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TerminalTargetReason {
    Offline,
    UpdateRequired,
    HomeUnavailable,
    AgentStopped,
}

impl TerminalTargetReason {
    /// The wire value, for `data.reason`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Offline => "offline",
            Self::UpdateRequired => "update-required",
            Self::HomeUnavailable => "home-unavailable",
            Self::AgentStopped => "agent-stopped",
        }
    }
}

/// One `terminal.targets` row, also the `target` of a `terminal.list` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalTarget {
    pub kind: TerminalTargetKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_agent_id: Option<String>,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_name: Option<String>,
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<TerminalTargetReason>,
}

/// `error.data.code` for a target that names no machine, or an agent not
/// in the workspace.
pub const TERMINAL_TARGET_UNKNOWN: &str = "terminal-target-unknown";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_parse_by_kind_and_refuse_extra_fields() {
        let parse = |v: serde_json::Value| serde_json::from_value::<TerminalTargetRequest>(v);
        assert_eq!(
            parse(serde_json::json!({ "kind": "home" })).unwrap(),
            TerminalTargetRequest::Home
        );
        assert_eq!(
            parse(serde_json::json!({ "kind": "agent", "remoteAgentId": "a1" })).unwrap(),
            TerminalTargetRequest::Agent {
                remote_agent_id: "a1".into()
            }
        );
        assert_eq!(
            parse(serde_json::json!({ "kind": "machine", "nodeId": "n1" })).unwrap(),
            TerminalTargetRequest::Machine {
                node_id: "n1".into()
            }
        );
        assert!(parse(serde_json::json!({ "kind": "machine" })).is_err());
        assert!(
            parse(serde_json::json!({ "kind": "agent", "remoteAgentId": "a", "x": 1 })).is_err()
        );
        assert!(parse(serde_json::json!({ "kind": "cloud" })).is_err());
    }

    #[test]
    fn rows_serialize_reason_in_kebab_case() {
        let row = TerminalTarget {
            kind: TerminalTargetKind::Machine,
            node_id: Some("n1".into()),
            remote_agent_id: None,
            label: "Mac Studio".into(),
            machine_name: None,
            available: false,
            reason: Some(TerminalTargetReason::UpdateRequired),
        };
        assert_eq!(
            serde_json::to_value(&row).unwrap(),
            serde_json::json!({
                "kind": "machine", "nodeId": "n1", "label": "Mac Studio",
                "available": false, "reason": "update-required"
            })
        );
    }
}
