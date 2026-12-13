//! The NATS envelope between orchestrator processes (design `v1`): JSON,
//! one message per envelope, on the tenant's subject. Internal: not part of
//! the client wire protocol.
use intent_core::Event;
use intent_store::{EventLink, EventSeq};
use serde::{Deserialize, Serialize};

use super::super::sequencer::RemoteBody;

/// The NATS header that repeats the envelope's origin, so a receiver drops
/// its own messages before it decodes the body.
pub(crate) const ORIGIN_HEADER: &str = "Intent-Origin";

/// The subject of `tenant`'s envelopes. Hex keeps any tenant id one valid
/// NATS token; `v1` is the envelope version.
pub(crate) fn subject(tenant: &str) -> String {
    use std::fmt::Write as _;
    let mut subject = String::from("intentd.ev.v1.t_");
    for byte in tenant.as_bytes() {
        let _ = write!(subject, "{byte:02x}");
    }
    subject
}

/// A request subject nobody subscribes to and the subject of its answer,
/// new at each call: `q_` and `r_` are never a tenant's `t_`, and stay
/// under the prefix the NATS user may publish and subscribe on.
pub(crate) fn probe_subjects() -> (String, String) {
    let id = uuid::Uuid::new_v4().simple();
    (
        format!("intentd.ev.v1.q_{id}"),
        format!("intentd.ev.v1.r_{id}"),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Kind {
    Durable,
    Transient,
}

#[derive(Serialize)]
struct Outgoing<'a> {
    origin: &'a str,
    oseq: u64,
    tenant: &'a str,
    kind: Kind,
    #[serde(skip_serializing_if = "Option::is_none")]
    seq: Option<EventSeq>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prev: Option<EventSeq>,
    #[serde(skip_serializing_if = "Option::is_none")]
    event: Option<&'a Event>,
}

/// The fields every envelope has, decoded without the event.
#[derive(Debug, Deserialize)]
pub(crate) struct Head {
    pub(crate) origin: String,
    pub(crate) oseq: u64,
    pub(crate) tenant: String,
    pub(crate) kind: Kind,
    #[serde(default)]
    pub(crate) seq: Option<EventSeq>,
    #[serde(default)]
    pub(crate) prev: Option<EventSeq>,
}

#[derive(Deserialize)]
struct WithEvent {
    #[serde(default)]
    event: Option<Event>,
}

/// Encode one envelope; `with_event = false` sends a durable event as a
/// reference (its row is in the log).
///
/// # Errors
/// When the event does not serialize.
pub(crate) fn encode(
    origin: &str,
    oseq: u64,
    tenant: &str,
    event: &Event,
    link: Option<EventLink>,
    with_event: bool,
) -> serde_json::Result<Vec<u8>> {
    serde_json::to_vec(&Outgoing {
        origin,
        oseq,
        tenant,
        kind: if link.is_some() {
            Kind::Durable
        } else {
            Kind::Transient
        },
        seq: link.map(|link| link.seq),
        prev: link.and_then(|link| link.prev),
        event: with_event.then_some(event),
    })
}

/// Decode an envelope's head, then its body. `None` when even the head does
/// not decode: the origin's next envelope shows the gap. A head whose event
/// does not decode is a reference when durable (the log has it) and a lost
/// envelope when transient.
pub(crate) fn decode(payload: &[u8]) -> Option<(Head, RemoteBody)> {
    let head: Head = serde_json::from_slice(payload).ok()?;
    let link = match (head.kind, head.seq) {
        (Kind::Durable, Some(seq)) => Some(EventLink {
            seq,
            prev: head.prev,
        }),
        (Kind::Durable, None) => return Some((head, RemoteBody::Undecodable)),
        (Kind::Transient, _) => None,
    };
    let body = match serde_json::from_slice::<WithEvent>(payload) {
        Ok(WithEvent { event: Some(event) }) => RemoteBody::Event(Box::new(event), link),
        Ok(WithEvent { event: None }) | Err(_) => match link {
            Some(link) if link.prev.is_some() => RemoteBody::Reference(link),
            _ => RemoteBody::Undecodable,
        },
    };
    Some((head, body))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event() -> Event {
        Event {
            id: "e1".into(),
            workspace_id: intent_core::WorkspaceId::from("ws-a"),
            timestamp: "now".into(),
            event_type: "note:updated".into(),
            actor: intent_core::EventActor::default(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: serde_json::json!({"k": 1}),
        }
    }

    #[test]
    fn the_subject_is_one_hex_token_per_tenant() {
        assert_eq!(subject("a.b *>"), "intentd.ev.v1.t_612e62202a3e");
        assert_eq!(subject("default"), "intentd.ev.v1.t_64656661756c74");
    }

    /// The probe's subjects stay inside the credentials' `intentd.ev.v1.`
    /// and are never a tenant's subject, whatever the tenant id.
    #[test]
    fn the_probe_subjects_are_never_a_tenant_subject() {
        let token = |subject: &str| -> String {
            let rest = subject
                .strip_prefix("intentd.ev.v1.")
                .unwrap_or_else(|| panic!("{subject} is outside intentd.ev.v1."));
            assert!(!rest.contains('.'), "{subject} is one token");
            rest.to_owned()
        };
        let (request, reply) = probe_subjects();
        assert_ne!(request, reply);
        assert_ne!(probe_subjects().0, request, "new at each call");
        for probe in [request, reply] {
            assert!(!token(&probe).starts_with("t_"), "{probe}");
        }
        for tenant in ["", "q_", "r_", "default"] {
            assert!(token(&subject(tenant)).starts_with("t_"), "{tenant:?}");
        }
    }

    #[test]
    fn a_durable_envelope_round_trips_with_its_link() {
        let link = EventLink {
            seq: 9,
            prev: Some(7),
        };
        let bytes = encode("p1", 3, "t", &event(), Some(link), true).unwrap();
        let (head, body) = decode(&bytes).unwrap();
        assert_eq!(
            (head.origin.as_str(), head.oseq, head.tenant.as_str()),
            ("p1", 3, "t")
        );
        let RemoteBody::Event(decoded, Some(got)) = body else {
            panic!("a durable event");
        };
        assert_eq!((decoded.id.as_str(), got), ("e1", link));
    }

    #[test]
    fn a_reference_and_a_transient_decode() {
        let link = EventLink {
            seq: 9,
            prev: Some(7),
        };
        let bytes = encode("p1", 4, "t", &event(), Some(link), false).unwrap();
        assert!(
            !String::from_utf8_lossy(&bytes).contains("e1"),
            "no payload"
        );
        assert!(matches!(decode(&bytes).unwrap().1, RemoteBody::Reference(got) if got == link));
        let bytes = encode("p1", 5, "t", &event(), None, true).unwrap();
        assert!(matches!(
            decode(&bytes).unwrap().1,
            RemoteBody::Event(_, None)
        ));
    }

    #[test]
    fn a_broken_body_is_a_reference_or_lost_and_a_broken_head_is_dropped() {
        let durable = br#"{"origin":"p","oseq":1,"tenant":"t","kind":"durable","seq":5,"prev":4,"event":{"id":1}}"#;
        assert!(matches!(
            decode(durable).unwrap().1,
            RemoteBody::Reference(_)
        ));
        let transient =
            br#"{"origin":"p","oseq":2,"tenant":"t","kind":"transient","event":7,"extra":true}"#;
        assert!(matches!(
            decode(transient).unwrap().1,
            RemoteBody::Undecodable
        ));
        assert!(decode(b"{\"origin\":\"p\"}").is_none());
        assert!(decode(b"not json").is_none());
    }
}
