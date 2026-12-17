//! Ephemeral turn-envelope hint naming the machine or mobile device the user
//! is messaging from in remote or orchestrator mode.
//!
//! Emitted once when the chat starts and again whenever the user switches
//! devices (including mobile phones/tablets). Never emitted on purely local
//! desktop chats, repeated turns from the same device, or non-human wakes.

use intent_core::{now_iso, AgentId, Client, ClientId, WorkspaceId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{AgentManager, TurnOptions};
use crate::agent_ops::QueuedMessage;

/// Durable per-session record of the last sender machine hinted to the model,
/// persisted under [`intent_core::LAST_SENDER_MACHINE_HINT_KEY`] on
/// `agent_session.metadata`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct HintedSenderMachine {
    pub client_id: String,
    pub label: String,
}

/// Prepared hint ready to embed in the turn envelope and commit once the turn
/// passes pre-delivery checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PreparedSenderMachineHint {
    pub text: String,
    pub record: HintedSenderMachine,
}

fn clean_single_line(raw: Option<&str>) -> Option<String> {
    let raw = raw?;
    let mut out = String::with_capacity(raw.len());
    let mut prev_space = true;
    for ch in raw.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
    let trimmed = out.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

pub(super) fn is_mobile_device_kind(kind: Option<&str>) -> bool {
    matches!(kind.map(str::trim), Some("phone" | "tablet" | "headset"))
}

fn device_kind_label(kind: &str) -> &str {
    match kind {
        "phone" => "mobile phone",
        "tablet" => "tablet",
        "headset" => "headset",
        "laptop" => "laptop",
        "macStudio" => "Mac Studio",
        "macMini" => "Mac mini",
        "desktop" => "desktop",
        "server" => "server",
        "cloudVm" => "cloud VM",
        other => other,
    }
}

fn mobile_platform_hint(app_name: Option<&str>) -> Option<&'static str> {
    let name = app_name?.to_ascii_lowercase();
    if name.contains("android") {
        Some("Android")
    } else if name.contains("ios") || name.contains("iphone") || name.contains("ipad") {
        Some("iOS")
    } else {
        None
    }
}

fn with_indefinite_article(phrase: &str) -> String {
    let starts_with_vowel = phrase
        .chars()
        .next()
        .is_some_and(|ch| matches!(ch.to_ascii_lowercase(), 'a' | 'e' | 'i' | 'o' | 'u'));
    if starts_with_vowel {
        format!("an {phrase}")
    } else {
        format!("a {phrase}")
    }
}

/// Format a human-readable description of the sender's machine or mobile device
/// from its persisted `client.hello` record. Returns `None` when the client
/// supplied no identifiable machine/device metadata (`prettyHostname`,
/// `hostname`, or `deviceKind`) — never falls back to a bare app name or raw
/// `clientId`.
pub(super) fn describe_client_machine(client: &Client) -> Option<String> {
    let pretty = clean_single_line(client.host.pretty_hostname.as_deref());
    let hostname = clean_single_line(client.host.hostname.as_deref());
    let raw_kind = clean_single_line(client.host.device_kind.as_deref());
    let app_name = clean_single_line(client.name.as_deref());

    if let Some(pretty) = pretty {
        let mut qualifiers = Vec::new();
        if let Some(kind) = raw_kind.as_deref() {
            let kind_label = device_kind_label(kind);
            if !pretty
                .to_ascii_lowercase()
                .contains(&kind_label.to_ascii_lowercase())
            {
                if is_mobile_device_kind(Some(kind)) {
                    if let Some(platform) = mobile_platform_hint(app_name.as_deref()) {
                        if pretty
                            .to_ascii_lowercase()
                            .contains(&platform.to_ascii_lowercase())
                        {
                            qualifiers.push(kind_label.to_owned());
                        } else {
                            qualifiers.push(format!("{platform} {kind_label}"));
                        }
                    } else {
                        qualifiers.push(kind_label.to_owned());
                    }
                } else {
                    qualifiers.push(kind_label.to_owned());
                }
            }
        }
        if let Some(host) = hostname.as_deref() {
            if !host.eq_ignore_ascii_case(&pretty) {
                qualifiers.push(format!("hostname: {host}"));
            }
        }
        return if qualifiers.is_empty() {
            Some(pretty)
        } else {
            Some(format!("{pretty} ({})", qualifiers.join(", ")))
        };
    }

    if let Some(host) = hostname {
        return match raw_kind.as_deref() {
            Some(kind) => Some(format!("{host} ({})", device_kind_label(kind))),
            None => Some(host),
        };
    }

    if let Some(kind) = raw_kind.as_deref() {
        let kind_label = device_kind_label(kind);
        let phrase = if is_mobile_device_kind(Some(kind)) {
            match mobile_platform_hint(app_name.as_deref()) {
                Some(platform) => format!("{platform} {kind_label}"),
                None => kind_label.to_owned(),
            }
        } else if kind == "desktop" {
            "desktop computer".to_owned()
        } else {
            kind_label.to_owned()
        };
        return Some(with_indefinite_article(&phrase));
    }

    None
}

pub(super) fn read_last_hint(metadata: Option<&Value>) -> Option<HintedSenderMachine> {
    let raw = metadata?.get(intent_core::LAST_SENDER_MACHINE_HINT_KEY)?;
    serde_json::from_value(raw.clone()).ok()
}

pub(super) fn turn_has_human_message(options: &TurnOptions) -> bool {
    if let Some(entries) = options.flushed_entries.as_deref() {
        if !entries.is_empty() {
            return entries.iter().any(|entry| {
                intent_core::is_human_authored_metadata(entry.message_metadata.as_ref())
            });
        }
    }
    intent_core::is_human_authored_metadata(options.message_metadata.as_ref())
}

pub(super) fn turn_human_submission_ids(options: &TurnOptions) -> Vec<String> {
    if let Some(entries) = options.flushed_entries.as_deref() {
        if !entries.is_empty() {
            return entries
                .iter()
                .filter(|entry| {
                    intent_core::is_human_authored_metadata(entry.message_metadata.as_ref())
                })
                .flat_map(QueuedMessage::submission_ids)
                .collect();
        }
    }
    if intent_core::is_human_authored_metadata(options.message_metadata.as_ref()) {
        options.queued_submission_ids.clone()
    } else {
        Vec::new()
    }
}

impl AgentManager {
    /// Prepare the ephemeral sender-machine hint for a turn when operating in
    /// remote or orchestrator mode (or after a previous hint in this chat).
    /// Returns `None` for non-human turns, purely local desktop chats,
    /// unidentified clients, and repeated turns from the same device.
    pub(super) async fn prepare_sender_machine_hint(
        &self,
        agent_id: &AgentId,
        options: &TurnOptions,
        recreated: bool,
    ) -> Option<PreparedSenderMachineHint> {
        if !turn_has_human_message(options) {
            return None;
        }
        let submission_ids = turn_human_submission_ids(options);
        if submission_ids.is_empty() {
            return None;
        }
        let client_id = match self
            .services
            .store
            .browser_sender_for_submissions(agent_id, &submission_ids)
            .await
        {
            Ok(Some(found)) => found,
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(
                    agent = %agent_id,
                    %error,
                    "sender machine hint: failed to look up submission sender"
                );
                None
            }
        }?;
        let is_remote_transport = self.services.is_client_remote_transport(&client_id);
        self.prepare_sender_machine_hint_for_client(
            agent_id,
            &client_id,
            is_remote_transport,
            recreated,
        )
        .await
    }

    /// Prepare the sender-machine hint for a `priority: "steer"` delivery.
    /// Live wire steers run before their row is persisted, so prefer the
    /// current request's ingress before falling back to stored submission
    /// provenance (for `agent.sendQueuedMessageNow { mode: "steer" }`).
    pub(super) async fn prepare_steer_sender_machine_hint(
        &self,
        agent_id: &AgentId,
        options: &TurnOptions,
    ) -> Option<PreparedSenderMachineHint> {
        if !turn_has_human_message(options) {
            return None;
        }
        let sender_recreated = self
            .sender_hint_recreated
            .lock()
            .unwrap()
            .contains(agent_id);
        if let Some(ingress) = intent_core::browser_message::current_ingress() {
            let client_id = ingress.client_id.as_ref()?;
            return self
                .prepare_sender_machine_hint_for_client(
                    agent_id,
                    client_id,
                    ingress.is_remote_transport,
                    sender_recreated,
                )
                .await;
        }
        self.prepare_sender_machine_hint(agent_id, options, sender_recreated)
            .await
    }

    async fn prepare_sender_machine_hint_for_client(
        &self,
        agent_id: &AgentId,
        client_id: &ClientId,
        is_remote_transport: bool,
        recreated: bool,
    ) -> Option<PreparedSenderMachineHint> {
        let client = self.services.store.get_client(client_id).await.ok()??;
        let label = describe_client_machine(&client)?;
        let session = self
            .services
            .store
            .get_agent_session_summary(agent_id)
            .await
            .ok()?;
        let stored_previous = read_last_hint(session.metadata.as_ref());
        let is_orchestrator = self.services.orchestrator_mode();
        let is_remote_agent = intent_core::remote_launch::RemotePlacementView::from_metadata(
            session.metadata.as_ref(),
        )
        .is_some();
        let is_remote_client =
            is_remote_transport || is_mobile_device_kind(client.host.device_kind.as_deref());

        if !(is_orchestrator || is_remote_agent || is_remote_client || stored_previous.is_some()) {
            return None;
        }

        let effective_previous = if recreated { None } else { stored_previous };
        if effective_previous
            .as_ref()
            .is_some_and(|prev| prev.client_id == client.id.as_str())
        {
            return None;
        }

        let text = crate::harness::latest().sender_machine_hint(
            &label,
            effective_previous.as_ref().map(|p| p.label.as_str()),
        )?;
        Some(PreparedSenderMachineHint {
            text,
            record: HintedSenderMachine {
                client_id: client.id.as_str().to_owned(),
                label,
            },
        })
    }

    /// Persist the hinted sender machine onto `agent_session.metadata` once the
    /// prompt is committed for delivery.
    pub(super) async fn commit_sender_machine_hint(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        record: &HintedSenderMachine,
    ) {
        persist_sender_machine_hint(
            &self.services,
            &self.sender_hint_recreated,
            workspace_id,
            agent_id,
            record,
        )
        .await;
    }
}

pub(super) async fn persist_sender_machine_hint(
    services: &crate::Services,
    sender_hint_recreated: &std::sync::Mutex<std::collections::HashSet<AgentId>>,
    workspace_id: &WorkspaceId,
    agent_id: &AgentId,
    record: &HintedSenderMachine,
) {
    sender_hint_recreated.lock().unwrap().remove(agent_id);
    let Ok(encoded) = serde_json::to_string(record) else {
        return;
    };
    if let Err(error) = services
        .store
        .set_agent_session_metadata_key_json(
            workspace_id,
            agent_id,
            intent_core::LAST_SENDER_MACHINE_HINT_KEY,
            &encoded,
            &now_iso(),
        )
        .await
    {
        tracing::warn!(
            agent = %agent_id,
            %error,
            "sender machine hint: failed to persist last hinted device"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::ClientHostInfo;
    use serde_json::json;

    fn client(
        id: &str,
        name: Option<&str>,
        pretty_hostname: Option<&str>,
        hostname: Option<&str>,
        device_kind: Option<&str>,
    ) -> Client {
        Client {
            id: ClientId::from(id),
            name: name.map(str::to_owned),
            capabilities: json!({}),
            host: ClientHostInfo {
                hostname: hostname.map(str::to_owned),
                pretty_hostname: pretty_hostname.map(str::to_owned),
                device_kind: device_kind.map(str::to_owned),
            },
            first_seen: String::new(),
            last_seen: String::new(),
            last_hello_at: Some(String::new()),
        }
    }

    #[test]
    fn describes_desktop_and_mobile_clients_cleanly() {
        assert_eq!(
            describe_client_machine(&client(
                "c1",
                Some("Intent Desktop"),
                Some("Clement's MacBook Pro"),
                Some("clements-mbp.local"),
                Some("laptop"),
            ))
            .as_deref(),
            Some("Clement's MacBook Pro (laptop, hostname: clements-mbp.local)")
        );
        assert_eq!(
            describe_client_machine(&client(
                "c2",
                Some("Intent Desktop"),
                Some("Clement's Mac Studio"),
                Some("studio.local"),
                Some("macStudio"),
            ))
            .as_deref(),
            Some("Clement's Mac Studio (hostname: studio.local)")
        );
        assert_eq!(
            describe_client_machine(&client(
                "c3",
                Some("Intent Desktop"),
                None,
                Some("dev-box.local"),
                Some("desktop"),
            ))
            .as_deref(),
            Some("dev-box.local (desktop)")
        );
        assert_eq!(
            describe_client_machine(&client("ios", Some("Intent"), None, None, Some("phone")))
                .as_deref(),
            Some("a mobile phone")
        );
        assert_eq!(
            describe_client_machine(&client("ipad", Some("Intent"), None, None, Some("tablet")))
                .as_deref(),
            Some("a tablet")
        );
        assert_eq!(
            describe_client_machine(&client(
                "android",
                Some("Intent Android"),
                None,
                None,
                Some("phone"),
            ))
            .as_deref(),
            Some("an Android mobile phone")
        );
        assert_eq!(
            describe_client_machine(&client(
                "ios-named",
                Some("Intent"),
                Some("Clement's iPhone"),
                None,
                Some("phone"),
            ))
            .as_deref(),
            Some("Clement's iPhone (mobile phone)")
        );
        assert_eq!(
            describe_client_machine(&client("anon", Some("Intent"), None, None, None)),
            None
        );
        assert_eq!(
            describe_client_machine(&client("anon2", Some("Intent Desktop"), None, None, None)),
            None
        );
        assert_eq!(
            describe_client_machine(&client("anon3", None, None, None, None)),
            None
        );
        assert_eq!(
            describe_client_machine(&client("e2e", Some("Remote E2E"), None, None, None)),
            None
        );
    }

    #[test]
    fn sanitizes_control_characters_in_machine_names() {
        assert_eq!(
            describe_client_machine(&client(
                "c1",
                Some("Intent Desktop"),
                Some("Office\nMac\tPro"),
                Some("office\r\n.local"),
                Some("laptop"),
            ))
            .as_deref(),
            Some("Office Mac Pro (laptop, hostname: office .local)")
        );
    }
}
