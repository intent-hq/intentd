//! Private monitor envelopes use the existing bus and bounded subscription
//! queue. Ordinary subscribers never receive their payload or metadata.
use std::sync::Arc;

use intent_core::repository_request::{
    RepositoryMonitorEventRecipient, RepositoryMonitorEventSource, RepositoryPrivateOutput,
};
use intent_core::{review_monitor::ReviewMonitorBinding, Event, Result};

pub(crate) enum BroadcastEvent {
    /// A public event (shared via `Arc<Event>` so fanout clones pointers, not
    /// payloads), its stored seq and chain link (`None` when transient) and the
    /// process that published it.
    Public(Arc<Event>, Option<intent_store::EventLink>, EnvelopeOrigin),
    Monitor(Box<MonitorEvent>),
    // Routing identity only; no message, binding, or private content.
    HistoryChanged(String),
    /// Local-only marker a networked fabric places where it lost `n`
    /// envelopes from another process (a transient gap, a NATS reconnect,
    /// a repair past its cap). Every subscription turns it into
    /// [`crate::events::Delivery::Lagged`]; it never leaves the process.
    #[cfg_attr(
        not(any(test, feature = "nats")),
        expect(dead_code, reason = "placed only by the NATS fabric (`nats` feature)")
    )]
    Lost(u64),
}

// Public-event writer tests inspect fields on ordinary broadcasts. A private
// envelope is never a public Event, including in a debug or test projection.
impl std::ops::Deref for BroadcastEvent {
    type Target = Event;
    fn deref(&self) -> &Event {
        match self {
            Self::Public(event, _, _) => event,
            Self::Monitor(_) | Self::HistoryChanged(_) | Self::Lost(_) => {
                panic!("private monitor event has no public projection")
            }
        }
    }
}

/// Which process put a public envelope on the fabric. Internal: never on the
/// wire and never shown to a subscriber. Every envelope this process
/// publishes is [`Self::Local`]; a networked fabric marks the envelopes it
/// receives from another process [`Self::Remote`] with that process's id, so
/// a consumer that must act only on its own process's work
/// ([`crate::events::SubscriptionFilter::local_origin_only`]) can skip them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum EnvelopeOrigin {
    /// Published by this process.
    #[default]
    Local,
    /// Received from the process with this origin id.
    #[cfg_attr(
        not(any(test, feature = "nats")),
        expect(
            dead_code,
            reason = "constructed by the NATS fabric (`nats` feature) and the LocalFabric test seam"
        )
    )]
    Remote(Arc<str>),
}

impl EnvelopeOrigin {
    /// Whether this process published the envelope.
    pub(crate) const fn is_local(&self) -> bool {
        matches!(self, Self::Local)
    }
}

pub(crate) struct MonitorEvent {
    pub(super) event: Event,
    pub(super) binding: Option<ReviewMonitorBinding>,
    pub(super) source: Arc<dyn RepositoryMonitorEventSource>,
}

pub(super) struct Recipient {
    pub owner: Arc<dyn RepositoryMonitorEventRecipient>,
    pub subscription_id: String,
}
impl Recipient {
    pub async fn project(&self, event: &MonitorEvent) -> Result<PrivateEventDelivery> {
        let output = self
            .owner
            .project(
                &event.event,
                event.binding.as_ref(),
                event.source.clone(),
                &self.subscription_id,
            )
            .await?;
        output.with_current(&mut || Ok(()))?;
        Ok(PrivateEventDelivery(output))
    }
}

/// Only an already authorized immutable native frame may leave the private bus
/// route. Generic `recv()` consumers discard it; native writers retain its guard.
pub struct PrivateEventDelivery(Arc<dyn RepositoryPrivateOutput>);
impl PrivateEventDelivery {
    #[must_use]
    pub fn into_output(self) -> Arc<dyn RepositoryPrivateOutput> {
        self.0
    }
}
impl std::fmt::Debug for PrivateEventDelivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrivateEventDelivery([withheld])")
    }
}
