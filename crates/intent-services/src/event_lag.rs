//! Lag recovery for event-bus subscriber loops (completion delivery,
//! auto-commit, and idle PR refresh).
//!
//! Each loop reads the in-process broadcast ring. When it falls behind, the
//! ring drops events and the subscription yields a
//! [`Delivery::Lagged`](crate::Delivery::Lagged) marker at the gap. Persisted
//! events are logged before they are broadcast, so the loop recovers by
//! re-reading its subscribed event types from the event log and running each
//! one it has not handled yet through the unchanged live handler.

use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::ops::ControlFlow;

#[cfg(test)]
use intent_core::events::{AGENT_DELETED, AGENT_FAILED, AGENT_IDLE, AGENT_RETIRED};
use intent_core::{now_iso, Event};
use intent_store::EventQuery;

use crate::{Delivery, Services};

/// Completion event types the completion delivery loop subscribes to and replays.
#[cfg(test)]
pub(crate) const COMPLETION_EVENT_TYPES: [&str; 4] =
    [AGENT_IDLE, AGENT_FAILED, AGENT_DELETED, AGENT_RETIRED];

/// How far before the newest handled event a replay starts. Publishers stamp
/// an event before it is committed, so a slow writer can commit an event
/// with an older stamp after a newer one; the window covers that, and the
/// seen set drops what the loop already handled.
const REPLAY_SKEW_MS: u64 = 30_000;
/// Log rows read per page during a replay. A replay reads every page: the
/// query is newest first, so a row cap would drop the oldest rows, which
/// are the ones the ring dropped.
const REPLAY_PAGE: i64 = 256;

/// What a subscriber loop has handled: the ids of handled events that a
/// replay can still read, and the newest event timestamp, bounded below by
/// the loop's start.
///
/// An id is forgotten only once its timestamp falls before the replay
/// window's start, which never moves back, so no replay can read it again.
/// Forgetting by count instead could let a replay handle a report-less
/// `agent:idle` twice and fire a watch re-armed since (no report identity
/// guards it) or run auto-commit twice for one idle.
///
/// A replay also reads ahead of the lag marker: rows whose live copies are
/// still queued behind it. Those ids are kept in `replayed`, apart from the
/// time-based forgetting, until no copy can still arrive. The writer
/// broadcasts in commit order, and every replayed row was committed before
/// the replay's read finished (`replayed_through`), so a live event stamped
/// after that point was committed, and broadcast, after every copy.
pub(crate) struct EventLagState {
    started_at: String,
    newest: Option<String>,
    seen: HashSet<String>,
    /// `(timestamp, id)` in handling order, for forgetting old ids.
    order: VecDeque<(String, String)>,
    /// Ids handled by a replay whose live copy may still be queued.
    replayed: HashSet<String>,
    /// When the latest replay's log read finished.
    replayed_through: Option<String>,
}

impl EventLagState {
    pub(crate) fn new(started_at: String) -> Self {
        Self {
            started_at,
            newest: None,
            seen: HashSet::new(),
            order: VecDeque::new(),
            replayed: HashSet::new(),
            replayed_through: None,
        }
    }

    /// A live event from the subscription: `true` when the loop must handle
    /// it, `false` when it was handled already (live or by a replay).
    pub(crate) fn first_sighting(&mut self, event: &Event) -> bool {
        if self.replayed.remove(&event.id) {
            return false;
        }
        if self
            .replayed_through
            .as_deref()
            .is_some_and(|through| event.timestamp.as_str() > through)
        {
            // Committed after the replay read, so every queued copy of a
            // replayed row has already been delivered.
            self.replayed.clear();
            self.replayed_through = None;
        }
        self.record(event)
    }

    /// Mark the end of a replay's log read; call it right after the read,
    /// before handling its rows.
    pub(crate) fn replay_read_at(&mut self, at: String) {
        if self
            .replayed_through
            .as_deref()
            .is_none_or(|through| at.as_str() > through)
        {
            self.replayed_through = Some(at);
        }
    }

    /// A row read by a replay: `true` when the loop must handle it. A handled
    /// row is remembered until its live copy (if any) has drained.
    pub(crate) fn first_replay_sighting(&mut self, event: &Event) -> bool {
        if !self.record(event) {
            return false;
        }
        self.replayed.insert(event.id.clone());
        true
    }

    /// Record `event` as handled; `false` when it was handled already.
    fn record(&mut self, event: &Event) -> bool {
        if !self.seen.insert(event.id.clone()) {
            return false;
        }
        self.order
            .push_back((event.timestamp.clone(), event.id.clone()));
        if self
            .newest
            .as_deref()
            .is_none_or(|n| event.timestamp.as_str() > n)
        {
            self.newest = Some(event.timestamp.clone());
        }
        // Forget ids no replay can read again. Handling order is close to
        // timestamp order; an out-of-order entry behind a newer one is kept
        // longer, which is safe.
        let cutoff = self.replay_since();
        while self.order.front().is_some_and(|(ts, _)| *ts < cutoff) {
            if let Some((_, id)) = self.order.pop_front() {
                self.seen.remove(&id);
            }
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
    /// Events of `event_types` logged since the loop's replay window opened,
    /// oldest first. A read error is logged and yields what was read so far.
    pub(crate) async fn events_for_lag_replay(
        &self,
        event_types: &[&str],
        state: &EventLagState,
        loop_name: &str,
    ) -> Vec<Event> {
        let since = state.replay_since();
        let mut events = Vec::new();
        loop {
            let query = EventQuery {
                event_types: event_types.iter().map(ToString::to_string).collect(),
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
                }
                Err(error) => {
                    tracing::warn!(%error, %since, loop_name, "event lag replay: event log read failed");
                    break;
                }
            }
        }
        // The log query is newest first; deliver in publish order.
        events.sort_by(|a, b| (&a.timestamp, &a.id).cmp(&(&b.timestamp, &b.id)));
        events
    }

    /// Deliver one [`Delivery`] to `handle`, deduplicating live events and
    /// replaying missed persisted events from the event log on
    /// [`Delivery::Lagged`]. Returns [`ControlFlow::Break`] if `handle` asks
    /// the subscriber loop to stop.
    pub(crate) async fn deliver_with_lag_replay<F, Fut>(
        &self,
        delivery: Delivery,
        lag: &mut EventLagState,
        event_types: &[&str],
        loop_name: &str,
        mut handle: F,
    ) -> ControlFlow<()>
    where
        F: FnMut(Event) -> Fut,
        Fut: Future<Output = ControlFlow<()>>,
    {
        match delivery {
            Delivery::Batch(events) => {
                for event in events {
                    if lag.first_sighting(&event) && handle(event).await.is_break() {
                        return ControlFlow::Break(());
                    }
                }
            }
            // The ring dropped events at this point. Persisted events are
            // logged before broadcast: replay the ones this loop has not
            // handled. The lag state also skips the live copies of replayed
            // rows still queued behind this marker.
            Delivery::Lagged(skipped) => {
                tracing::warn!(
                    skipped,
                    loop_name,
                    "event bus subscriber lagged; replaying events from the event log"
                );
                let events = self
                    .events_for_lag_replay(event_types, lag, loop_name)
                    .await;
                lag.replay_read_at(now_iso());
                for event in events {
                    if lag.first_replay_sighting(&event) && handle(event).await.is_break() {
                        return ControlFlow::Break(());
                    }
                }
            }
            Delivery::Fence(_) | Delivery::Monitor(_) | Delivery::HistoryChanged => {}
        }
        ControlFlow::Continue(())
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
        let mut state = EventLagState::new("2026-01-01T00:00:00.000000000Z".into());
        let e = event("a", "2026-01-01T00:01:00.000000000Z");
        assert!(state.first_sighting(&e));
        assert!(!state.first_sighting(&e));
    }

    #[test]
    fn the_replay_window_trails_the_newest_event_but_not_the_start() {
        let mut state = EventLagState::new("2026-01-01T00:00:00.000000000Z".into());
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
    fn an_id_is_forgotten_only_once_no_replay_can_read_it() {
        let mut state = EventLagState::new("2026-01-01T00:00:00.000000000Z".into());
        let old = event("old", "2026-01-01T00:01:00.000000000Z");
        state.first_sighting(&old);
        // 20 s later: still inside the next replay's window, so remembered.
        state.first_sighting(&event("mid", "2026-01-01T00:01:20.000000000Z"));
        assert!(state.seen.contains("old"));
        assert!(!state.first_sighting(&old));
        // 40 s later: the window starts at 00:01:10, after `old`.
        state.first_sighting(&event("new", "2026-01-01T00:01:40.000000000Z"));
        assert!(!state.seen.contains("old"), "an unreadable id is forgotten");
        assert!(state.seen.contains("mid"), "a readable id is kept");
        assert!(old.timestamp < state.replay_since());
    }

    /// A replay spanning more than the skew window: handling its newer rows
    /// forgets the older ids for re-reads, but their live copies still
    /// queued behind the lag marker must not be handled again (a report-less
    /// idle would fire a watch re-armed after the replay).
    #[test]
    fn queued_copies_of_a_long_replay_are_not_handled_again() {
        let mut state = EventLagState::new("2026-01-01T00:00:00.000000000Z".into());
        let old = event("old", "2026-01-01T00:00:10.000000000Z");
        let new = event("new", "2026-01-01T00:02:00.000000000Z");
        state.replay_read_at("2026-01-01T00:02:01.000000000Z".into());
        assert!(state.first_replay_sighting(&old));
        assert!(state.first_replay_sighting(&new));
        assert!(
            !state.seen.contains("old"),
            "the newer row moved the window past the older one"
        );
        // The live copies drain after the replay.
        assert!(!state.first_sighting(&old), "queued copy of an old row");
        assert!(!state.first_sighting(&new), "queued copy of a new row");
        // A row committed after the read but stamped before it is still new.
        let late = event("late", "2026-01-01T00:02:00.500000000Z");
        assert!(state.first_sighting(&late));
        // An event stamped after the read proves the copies have drained.
        let next = event("next", "2026-01-01T00:02:05.000000000Z");
        assert!(state.first_sighting(&next));
        assert!(state.replayed.is_empty());
        assert!(state.replayed_through.is_none());
    }

    #[test]
    fn a_later_replay_keeps_the_later_read_boundary() {
        let mut state = EventLagState::new("2026-01-01T00:00:00.000000000Z".into());
        state.replay_read_at("2026-01-01T00:01:00.000000000Z".into());
        state.replay_read_at("2026-01-01T00:00:30.000000000Z".into());
        assert_eq!(
            state.replayed_through.as_deref(),
            Some("2026-01-01T00:01:00.000000000Z")
        );
    }

    #[test]
    fn many_events_in_one_window_are_all_remembered() {
        let mut state = EventLagState::new("2026-01-01T00:00:00.000000000Z".into());
        for i in 0..10_000 {
            state.first_sighting(&event(&i.to_string(), "2026-01-01T00:01:00.000000000Z"));
        }
        assert_eq!(state.seen.len(), 10_000);
        assert!(!state.first_sighting(&event("0", "2026-01-01T00:01:00.000000000Z")));
    }
}
