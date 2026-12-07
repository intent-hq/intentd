//! Lag recovery for the completion delivery loop.
//!
//! The loop reads the in-process broadcast ring. When it falls behind, the
//! ring drops events and the subscription yields a
//! [`Delivery::Lagged`](crate::Delivery::Lagged) marker at the gap. The four
//! completion events are persisted before they are broadcast, so the loop
//! recovers by re-reading them from the event log and running each one it has
//! not handled yet through the unchanged live handler. The replayed events
//! are the real ones, so the live delivery rule applies exactly (deferrals,
//! report bypass, group recording and the parent's group seal).

use std::collections::{HashSet, VecDeque};

use intent_core::events::{AGENT_DELETED, AGENT_FAILED, AGENT_IDLE, AGENT_RETIRED};
use intent_core::Event;
use intent_store::EventQuery;

use crate::Services;

/// Completion event types the loop subscribes to and replays.
pub(crate) const COMPLETION_EVENT_TYPES: [&str; 4] =
    [AGENT_IDLE, AGENT_FAILED, AGENT_DELETED, AGENT_RETIRED];

/// How far before the newest handled event a replay starts. Publishers stamp
/// an event before it is committed, so a slow writer can commit an event
/// with an older stamp after a newer one; the window covers that, and the
/// seen set drops what the loop already handled.
const REPLAY_SKEW_MS: u64 = 30_000;
/// Event ids remembered for de-duplication. Covers far more completions than
/// one replay window holds; an id that falls out is harmless (its watch is
/// already retired, so a second pass finds nothing to deliver).
const SEEN_CAPACITY: usize = 4_096;
/// Log rows read per page during a replay.
const REPLAY_PAGE: i64 = 256;
/// Upper bound on rows one replay reads.
const REPLAY_MAX: usize = 4_096;

/// What the completion loop has handled: recent event ids and the newest
/// event timestamp, bounded below by the loop's start.
pub(crate) struct CompletionLagState {
    started_at: String,
    newest: Option<String>,
    seen: HashSet<String>,
    order: VecDeque<String>,
}

impl CompletionLagState {
    pub(crate) fn new(started_at: String) -> Self {
        Self {
            started_at,
            newest: None,
            seen: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    /// Record `event` as handled; `false` when it was handled already.
    pub(crate) fn first_sighting(&mut self, event: &Event) -> bool {
        if !self.seen.insert(event.id.clone()) {
            return false;
        }
        self.order.push_back(event.id.clone());
        if self.order.len() > SEEN_CAPACITY {
            if let Some(old) = self.order.pop_front() {
                self.seen.remove(&old);
            }
        }
        if self
            .newest
            .as_deref()
            .is_none_or(|n| event.timestamp.as_str() > n)
        {
            self.newest = Some(event.timestamp.clone());
        }
        true
    }

    /// Start of the replay window: the newest handled event minus the skew,
    /// never before the loop subscribed (earlier completions belong to
    /// startup recovery, not to this loop).
    fn replay_since(&self) -> String {
        let back = self
            .newest
            .as_deref()
            .and_then(|n| intent_core::iso_minus_ms(n, REPLAY_SKEW_MS));
        match back {
            Some(since) if since > self.started_at => since,
            _ => self.started_at.clone(),
        }
    }
}

impl Services {
    /// Completion events logged since the loop's replay window opened, oldest
    /// first. A read error is logged and yields what was read so far.
    pub(crate) async fn completion_events_for_replay(
        &self,
        state: &CompletionLagState,
    ) -> Vec<Event> {
        let since = state.replay_since();
        let mut events = Vec::new();
        loop {
            let query = EventQuery {
                event_types: COMPLETION_EVENT_TYPES
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
                since: Some(since.clone()),
                limit: Some(REPLAY_PAGE),
                offset: Some(i64::try_from(events.len()).unwrap_or(i64::MAX)),
                ..Default::default()
            };
            match self.store.query_events(&query).await {
                Ok(page) => {
                    let short = page.len() < usize::try_from(REPLAY_PAGE).unwrap_or(usize::MAX);
                    events.extend(page);
                    if short {
                        break;
                    }
                    if events.len() >= REPLAY_MAX {
                        tracing::warn!(
                            read = events.len(),
                            %since,
                            "completion lag replay hit its row cap; older completions rely on reconcile"
                        );
                        break;
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, %since, "completion lag replay: event log read failed");
                    break;
                }
            }
        }
        // The log query is newest first; deliver in publish order.
        events.sort_by(|a, b| (&a.timestamp, &a.id).cmp(&(&b.timestamp, &b.id)));
        events
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(id: &str, timestamp: &str) -> Event {
        Event {
            id: id.to_string(),
            workspace_id: intent_core::WorkspaceId::new(),
            timestamp: timestamp.to_string(),
            event_type: AGENT_IDLE.to_string(),
            actor: intent_core::EventActor::default(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: serde_json::Value::Null,
        }
    }

    #[test]
    fn a_handled_event_is_not_handled_twice() {
        let mut state = CompletionLagState::new("2026-01-01T00:00:00.000000000Z".into());
        let e = event("a", "2026-01-01T00:01:00.000000000Z");
        assert!(state.first_sighting(&e));
        assert!(!state.first_sighting(&e));
    }

    #[test]
    fn the_replay_window_trails_the_newest_event_but_not_the_start() {
        let mut state = CompletionLagState::new("2026-01-01T00:00:00.000000000Z".into());
        assert_eq!(state.replay_since(), "2026-01-01T00:00:00.000000000Z");
        state.first_sighting(&event("a", "2026-01-01T00:00:10.000000000Z"));
        assert_eq!(
            state.replay_since(),
            "2026-01-01T00:00:00.000000000Z",
            "never before the loop subscribed"
        );
        state.first_sighting(&event("b", "2026-01-01T00:05:00.000000000Z"));
        state.first_sighting(&event("c", "2026-01-01T00:01:00.000000000Z"));
        assert_eq!(state.replay_since(), "2026-01-01T00:04:30.000000000Z");
    }

    #[test]
    fn the_seen_set_is_bounded() {
        let mut state = CompletionLagState::new("2026-01-01T00:00:00.000000000Z".into());
        for i in 0..=SEEN_CAPACITY {
            state.first_sighting(&event(&i.to_string(), "2026-01-01T00:01:00.000000000Z"));
        }
        assert_eq!(state.seen.len(), SEEN_CAPACITY);
        assert!(state.first_sighting(&event("0", "2026-01-01T00:01:00.000000000Z")));
    }
}
