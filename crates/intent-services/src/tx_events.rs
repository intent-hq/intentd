//! Writes whose events commit with the row they announce (monorepo
//! `docs/ARCHITECTURE.md`, gate family "Write, then publish in order").
//!
//! A gate that once held an in-process lock from a store write until its
//! event was published now passes the store an [`intent_store::TxEvents`]:
//! the store builds the events from the write's outcome inside the write
//! transaction, appends them there, and hands them to the event bus after
//! the commit. Then the event log's seq order is the rows' commit order
//! across every process of a tenant, which no in-process lock can give.
//!
//! [`TxEventPlan`] is the services half: the caller attribution resolved
//! once before the transaction, and the bus to hand the events to.

use std::sync::Arc;

use intent_core::Event;
use intent_store::{CommittedEvents, EventLink, NewEvent};

use crate::events::bus::AppendStamp;
use crate::events::EventBus;
use crate::Services;

/// How a write appends its events in its own transaction: the caller's
/// attribution and the bus that takes the committed events.
#[derive(Clone)]
pub struct TxEventPlan {
    bus: EventBus,
    stamp: AppendStamp,
}

impl std::fmt::Debug for TxEventPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxEventPlan").finish_non_exhaustive()
    }
}

impl TxEventPlan {
    /// The events of `events` the transaction appends, attributed as
    /// [`EventBus::publish`] would; the ones `publish` routes specially (a
    /// machine home record's events, which are never stored, among others)
    /// are left out for [`Services::publish_after_write`].
    #[must_use]
    pub fn appendable(&self, events: Vec<NewEvent>) -> Vec<NewEvent> {
        self.stamp.appendable(events)
    }

    /// The hand-off that puts the committed events on the bus.
    #[must_use]
    pub fn hand_off(&self) -> Arc<dyn CommittedEvents> {
        Arc::new(self.bus.clone())
    }

    /// [`Self::hand_off`] after `before` has seen the committed events: for
    /// process-local state their subscribers read (a desktop assignment
    /// generation). `before` runs while the store still holds the writer
    /// slot, so it must not wait or touch the store.
    #[must_use]
    pub fn hand_off_after<F>(&self, before: F) -> Arc<dyn CommittedEvents>
    where
        F: Fn(&[(Event, EventLink)]) + Send + Sync + 'static,
    {
        Arc::new(BeforeHandOff {
            before,
            bus: self.bus.clone(),
        })
    }
}

struct BeforeHandOff<F> {
    before: F,
    bus: EventBus,
}

impl<F: Fn(&[(Event, EventLink)]) + Send + Sync> CommittedEvents for BeforeHandOff<F> {
    fn committed(&self, events: &[(Event, EventLink)]) {
        (self.before)(events);
        CommittedEvents::committed(&self.bus, events);
    }
}

impl Services {
    /// How this call's writes append their events in their own
    /// transaction, or `None` when no event bus is wired or it has shut
    /// down: then the caller writes as before and publishes through
    /// [`Self::publish_after_write`].
    pub async fn tx_event_plan(&self) -> Option<TxEventPlan> {
        let bus = self.event_bus.as_ref()?;
        match bus.append_stamp().await {
            Ok(stamp) => Some(TxEventPlan {
                bus: bus.clone(),
                stamp,
            }),
            Err(e) => {
                tracing::debug!(error = %e, "event bus closed: writing without events");
                None
            }
        }
    }

    /// Publish what a write's transaction did not append: with a `plan`,
    /// only the events it left out ([`TxEventPlan::appendable`]); without
    /// one, every event, as the write-then-publish path did.
    pub async fn publish_after_write(&self, plan: Option<&TxEventPlan>, events: Vec<NewEvent>) {
        for event in events {
            if plan.is_none() || EventBus::routes_specially(&event) {
                crate::publish_event(self.event_bus.as_ref(), event).await;
            }
        }
    }
}
