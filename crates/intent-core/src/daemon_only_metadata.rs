//! Message metadata fields only the daemon may set (PROTOCOL §5.5 sender
//! attribution, §5.17 lineage sender). Every sanitizer reads this one list,
//! so a new field is covered on every send and import path at once
//! (intentd#4037 and #4047 found the gaps one path at a time).
//!
//! The rule applies to the top-level message metadata, which is what the app
//! reads. Merged queue contributions get the person and agent rules from the
//! sender step in intent-services.

use serde_json::{Map, Value};

/// Why only the daemon may set a field, which decides where it survives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DaemonOnlyKind {
    /// Set with the person stamp from the bound wire caller.
    PersonStamp,
    /// Names the sending agent; stamped from the bound agent caller.
    AgentSender,
    /// Names another workspace (or the Assistant) as the sender. Only a send
    /// the daemon composes keeps it.
    ComposedSender,
    /// The daemon's mark that it composed the message. Only a composed send
    /// keeps it, and no stored history can vouch for it.
    ComposedProvenance,
}

/// Where caller-supplied metadata comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataSource {
    /// A live send or appended row: every daemon-only field is the daemon's
    /// to set.
    Caller,
    /// Stored history (a workspace import, an administrator's transcript
    /// swap): who sent each message is kept, but not the mark that this
    /// daemon composed it.
    History,
}

impl DaemonOnlyKind {
    /// `true` when caller-supplied metadata from `source` must lose a field
    /// of this kind.
    #[must_use]
    pub const fn dropped_from(self, source: MetadataSource) -> bool {
        match source {
            MetadataSource::Caller => true,
            MetadataSource::History => matches!(self, Self::ComposedProvenance),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DaemonOnlyKey {
    pub key: &'static str,
    pub kind: DaemonOnlyKind,
}

const fn key(key: &'static str, kind: DaemonOnlyKind) -> DaemonOnlyKey {
    DaemonOnlyKey { key, kind }
}

pub const FROM_AGENT_ID_KEY: &str = "fromAgentId";
pub const FROM_AGENT_NAME_KEY: &str = "fromAgentName";
pub const FROM_WORKSPACE_ID_KEY: &str = "fromWorkspaceId";
pub const SENDER_VERIFIED_KEY: &str = "senderVerified";

/// Every daemon-only metadata key.
pub const DAEMON_ONLY_KEYS: &[DaemonOnlyKey] = &[
    key(crate::FROM_PRINCIPAL_ID_KEY, DaemonOnlyKind::PersonStamp),
    key(
        crate::human_author::HUMAN_AUTHOR_KEY,
        DaemonOnlyKind::PersonStamp,
    ),
    key("submissionIds", DaemonOnlyKind::PersonStamp),
    key("recoverySources", DaemonOnlyKind::PersonStamp),
    key(FROM_AGENT_ID_KEY, DaemonOnlyKind::AgentSender),
    key(FROM_AGENT_NAME_KEY, DaemonOnlyKind::AgentSender),
    key(FROM_WORKSPACE_ID_KEY, DaemonOnlyKind::ComposedSender),
    key(SENDER_VERIFIED_KEY, DaemonOnlyKind::ComposedProvenance),
];

/// `type` values only a composed send carries: the app shows them as from
/// another workspace or from the Assistant. Their other fields
/// (`sourceUrl`, `sourceMessageId`) mean nothing without the type.
pub const COMPOSED_SENDER_TYPES: &[&str] = &["lineage_message", "chief_message"];

/// The keys of the kinds `kind` selects.
pub fn keys_where(kind: impl Fn(DaemonOnlyKind) -> bool) -> impl Iterator<Item = &'static str> {
    DAEMON_ONLY_KEYS
        .iter()
        .filter(move |k| kind(k.kind))
        .map(|k| k.key)
}

/// The keys caller-supplied metadata from `source` must lose.
pub fn dropped_keys(source: MetadataSource) -> impl Iterator<Item = &'static str> {
    keys_where(move |kind| kind.dropped_from(source))
}

/// Remove the keys of the kinds `kind` selects.
pub fn remove_kinds(obj: &mut Map<String, Value>, kind: impl Fn(DaemonOnlyKind) -> bool) {
    for key in keys_where(kind) {
        obj.remove(key);
    }
}

/// `true` when `obj` names a composed sender type.
#[must_use]
pub fn has_composed_sender_type(obj: &Map<String, Value>) -> bool {
    obj.get("type")
        .and_then(Value::as_str)
        .is_some_and(|kind| COMPOSED_SENDER_TYPES.contains(&kind))
}

/// Drop the fields only a composed send may carry: the composed-sender keys
/// and a composed `type`, which becomes `replacement` (or is removed).
pub fn drop_composed_sender(obj: &mut Map<String, Value>, replacement: Option<&str>) {
    remove_kinds(obj, |kind| {
        matches!(
            kind,
            DaemonOnlyKind::ComposedSender | DaemonOnlyKind::ComposedProvenance
        )
    });
    if has_composed_sender_type(obj) {
        match replacement {
            Some(kind) => {
                obj.insert("type".to_string(), Value::String(kind.to_string()));
            }
            None => {
                obj.remove("type");
            }
        }
    }
}

/// Drop what caller-supplied metadata from `source` may not carry. Caller
/// metadata also loses a composed `type`. A non-object value carries none.
pub fn strip(metadata: &mut Value, source: MetadataSource) {
    let Some(obj) = metadata.as_object_mut() else {
        return;
    };
    remove_kinds(obj, |kind| kind.dropped_from(source));
    if source == MetadataSource::Caller {
        drop_composed_sender(obj, None);
    }
}

/// Forged metadata for tests: every daemon-only key with a value the daemon
/// never writes, so a surviving copy is the caller's.
#[doc(hidden)]
pub mod testing {
    use super::{DaemonOnlyKind, MetadataSource, COMPOSED_SENDER_TYPES, DAEMON_ONLY_KEYS};
    use serde_json::{json, Map, Value};

    fn forged_value(key: &str, kind: DaemonOnlyKind) -> Value {
        match kind {
            DaemonOnlyKind::ComposedProvenance => json!(true),
            _ => json!(format!("forged:{key}")),
        }
    }

    /// Every daemon-only key forged, `type` set to `kind` (a composed type),
    /// plus `keep: 1`, which every path must keep.
    #[must_use]
    pub fn forged(kind: &str) -> Value {
        let mut obj: Map<String, Value> = DAEMON_ONLY_KEYS
            .iter()
            .map(|k| (k.key.to_string(), forged_value(k.key, k.kind)))
            .collect();
        obj.insert("type".into(), json!(kind));
        obj.insert("keep".into(), json!(1));
        Value::Object(obj)
    }

    /// The forged keys still in `metadata` that `source` must drop, and
    /// `type` when a composed type survives caller metadata.
    #[must_use]
    pub fn survivors(metadata: &Value, source: MetadataSource) -> Vec<&'static str> {
        let mut out: Vec<&'static str> = DAEMON_ONLY_KEYS
            .iter()
            .filter(|k| k.kind.dropped_from(source))
            .filter(|k| metadata.get(k.key) == Some(&forged_value(k.key, k.kind)))
            .map(|k| k.key)
            .collect();
        let composed = metadata
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|kind| COMPOSED_SENDER_TYPES.contains(&kind));
        if source == MetadataSource::Caller && composed {
            out.push("type");
        }
        out
    }

    /// The forged keys a composed send lost.
    #[must_use]
    pub fn lost_by_composed_send(metadata: &Value, kind: &str) -> Vec<&'static str> {
        let mut out: Vec<&'static str> = DAEMON_ONLY_KEYS
            .iter()
            .filter(|k| {
                matches!(
                    k.kind,
                    DaemonOnlyKind::ComposedSender | DaemonOnlyKind::ComposedProvenance
                )
            })
            .filter(|k| metadata.get(k.key) != Some(&forged_value(k.key, k.kind)))
            .map(|k| k.key)
            .collect();
        if metadata.get("type").and_then(Value::as_str) != Some(kind) {
            out.push("type");
        }
        out
    }
}
