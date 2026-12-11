//! Subscription filter engine (§10).
//!
//! Pure, transport-agnostic matching ported wire-for-wire from
//! `~/src/intent/`: the event-type glob/exact rules in
//! `event-filter-engine.ts` + `agent-subscriptions/.../matching-saga.ts`
//! (`matchesFilter`), the bare-`*` expansion in `ws-event-api.ts`
//! (`resolveSubscriptionEventTypes`), and the `excludeSelf` / `batchWindow`
//! defaults of `ws.event.subscribe`. The richer bus that consumes these lives
//! in [`super::bus`].

use std::time::Duration;

use intent_core::events::{
    is_collaborator_event_type, NOTE_PRESENCE, PRESENCE_CHANGED, PR_MONITOR_REFRESHED,
};
use intent_core::{parse_iso, ActorType, Event};

/// Category wildcards that a bare `*` subscription expands to. Mirrors
/// `VALID_EVENT_CATEGORY_WILDCARDS` in `ws-event-api.ts`.
pub(crate) const VALID_EVENT_CATEGORY_WILDCARDS: &[&str] = &[
    "agent:*",
    "file:*",
    "task:*",
    "git:*",
    "note:*",
    "terminal:*",
    "test:*",
    "build:*",
    "workspace:*",
    "spec:*",
    "goal:*",
    "comment:*",
];

/// Category wildcards a bare `*` expands to for AGENT subscribers
/// (monorepo#1229): every entry of [`VALID_EVENT_CATEGORY_WILDCARDS`] except
/// `agent:*` — agent events are internal for agent callers, who watch other
/// agents via `ws.agent.watch` instead.
pub(crate) const AGENT_SUBSCRIBABLE_CATEGORY_WILDCARDS: &[&str] = &[
    "file:*",
    "task:*",
    "git:*",
    "note:*",
    "terminal:*",
    "test:*",
    "build:*",
    "workspace:*",
    "spec:*",
    "goal:*",
    "comment:*",
];

/// Whether an event type (or subscription pattern) is off-limits to
/// agent-owned event subscriptions (monorepo#1229): every `agent:`-prefixed
/// type — transcript/tool/stream traffic, lifecycle, and the observability
/// events the original TS hard-excluded as `INTERNAL_OBSERVABILITY_EVENTS` —
/// plus the high-volume streaming types outside the `agent:` prefix:
/// `chat:stream:delta` and the transient presence pair (`presence:changed`,
/// `note:presence` — up to ten caret moves a second per viewer, multiplayer
/// w5; a `note:*` subscriber must not be woken by them), and the UI-only
/// `prMonitor:refreshed` re-read hint (merge-queue movement must never wake
/// an agent; agents read the queue entry on request). The prefix rule also
/// covers the `agent:*` pattern itself.
/// Human-only `discussion:` events are never admitted or delivered to
/// agent-owned event subscriptions, including restored subscriptions.
pub(crate) fn is_agent_restricted_event_type(event_type: &str) -> bool {
    event_type.starts_with("agent:")
        || event_type.starts_with("discussion:")
        || event_type == "chat:stream:delta"
        || event_type == PRESENCE_CHANGED
        || event_type == NOTE_PRESENCE
        || event_type == PR_MONITOR_REFRESHED
}

/// Whether an event type travels ONLY on its scoped subscription channel and
/// never on the `events.subscribe` firehose (multiplayer w5): `note:presence`
/// is delivered exclusively to `note.presence.subscribe` lease holders of the
/// note — a `note:*`, exact-type or unfiltered raw subscriber of the same
/// workspace must receive zero caret frames.
pub(crate) fn is_channel_only_event_type(event_type: &str) -> bool {
    event_type == NOTE_PRESENCE
}

/// Default coalescing window applied when a subscriber requests batching
/// without a value (TS `options.batchWindow || 500`).
pub(crate) const DEFAULT_BATCH_WINDOW: Duration = Duration::from_millis(500);

/// Criteria a [`super::bus::Subscription`] matches events against. Empty
/// collections / `None` fields are ignored (AND-combined like the TS filter).
#[derive(Debug, Clone, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "orthogonal subscription filters compose independently; member delivery still rechecks durable authority"
)]
pub struct SubscriptionFilter {
    /// Event-type patterns; empty matches every type. Each entry is an exact
    /// type or a `prefix:*` wildcard (see [`event_type_matches`]).
    pub event_types: Vec<String>,
    /// When set, `actor.id` must be one of these.
    pub actor_ids: Vec<String>,
    /// When set, events whose `actor.id` is listed are dropped (`excludeSelf`).
    pub exclude_actor_ids: Vec<String>,
    /// When set, `actor.type` must be one of these.
    pub actor_types: Vec<ActorType>,
    /// When set, drop events with a `timestamp` strictly before this instant.
    pub since: Option<String>,
    /// When set, scope to a single workspace (`createEventTypeSubscriptionFilters`).
    pub workspace_id: Option<String>,
    /// When set, coalesce matched events within this window (`batchWindow`).
    pub batch_window: Option<Duration>,
    /// When set, events failing [`is_agent_restricted_event_type`] never match
    /// — the match-time guard for agent-owned subscriptions (monorepo#1229),
    /// which also narrows rehydrated legacy `agent:*` rows. FE-facing
    /// subscriptions leave this `false` and keep the full stream.
    pub exclude_agent_events: bool,
    /// When set, only types on [`intent_core::events::COLLABORATOR_EVENT_TYPES`]
    /// ever match — the match-time guard for subscriptions owned by a
    /// non-administrator connection (multiplayer w3, default-deny). Applied
    /// before the pattern check, so a `terminal:*` or `client:*` pattern is
    /// accepted at subscribe time but stays silent.
    pub collaborator_only: bool,
    /// Admit the safe member execution/prompt additions, subject to the
    /// transport's delivery-time durable role and workspace check.
    pub member_execution_events: bool,
    /// When set, types on [`is_channel_only_event_type`] never match — the
    /// match-time guard for the raw `events.subscribe` firehose (owner and
    /// collaborator alike), which keeps `note:presence` on the lease-gated
    /// note channel. The channel forwarders leave this `false`.
    pub exclude_channel_only: bool,
    /// When set, only envelopes this process published match: an event a
    /// networked fabric received from another process is skipped. Internal
    /// and never on the wire. For owner consumers whose work the origin
    /// process already did (the git-status refresher: the process whose
    /// watcher saw a `file:*` change runs that refresh). Applied by the
    /// bus's delivery task, which alone sees an envelope's origin.
    pub local_origin_only: bool,
}

impl SubscriptionFilter {
    /// Build the filter for `ws.event.subscribe(eventTypes, { excludeSelf,
    /// batchWindow })`. Bare `*` expands to the category wildcards;
    /// `exclude_self` (default `true` in the TS) drops the subscriber's own
    /// events; `batch_window` defaults to [`DEFAULT_BATCH_WINDOW`], and a
    /// zero window is treated as unset (TS `batchWindow || 500`).
    #[cfg(test)]
    pub(crate) fn for_subscriber(
        event_types: &[String],
        self_actor_id: Option<&str>,
        exclude_self: bool,
        batch_window: Option<Duration>,
    ) -> Self {
        let exclude_actor_ids = match (exclude_self, self_actor_id) {
            (true, Some(id)) => vec![id.to_string()],
            _ => Vec::new(),
        };
        let batch_window = match batch_window {
            Some(d) if !d.is_zero() => Some(d),
            _ => Some(DEFAULT_BATCH_WINDOW),
        };
        Self {
            event_types: resolve_event_types(event_types),
            exclude_actor_ids,
            batch_window,
            ..Default::default()
        }
    }
}

/// Expand subscription event types: a bare `*` becomes every entry of
/// [`VALID_EVENT_CATEGORY_WILDCARDS`]; all other entries pass through
/// unchanged. Mirrors `resolveSubscriptionEventTypes`.
pub(crate) fn resolve_event_types(event_types: &[String]) -> Vec<String> {
    let mut resolved = Vec::new();
    for ev in event_types {
        if ev == "*" {
            resolved.extend(
                VALID_EVENT_CATEGORY_WILDCARDS
                    .iter()
                    .map(std::string::ToString::to_string),
            );
        } else {
            resolved.push(ev.clone());
        }
    }
    resolved
}

/// [`resolve_event_types`] for AGENT subscribers (monorepo#1229): a bare `*`
/// silently narrows to [`AGENT_SUBSCRIBABLE_CATEGORY_WILDCARDS`] (no
/// `agent:*`); all other entries pass through unchanged — explicit restricted
/// types are rejected upstream at subscribe time, before resolution.
pub(crate) fn resolve_event_types_for_agent(event_types: &[String]) -> Vec<String> {
    let mut resolved = Vec::new();
    for ev in event_types {
        if ev == "*" {
            resolved.extend(
                AGENT_SUBSCRIBABLE_CATEGORY_WILDCARDS
                    .iter()
                    .map(std::string::ToString::to_string),
            );
        } else {
            resolved.push(ev.clone());
        }
    }
    resolved
}

/// Match one event type against one pattern. A `prefix:*` pattern matches any
/// type starting with `prefix:`; every other pattern is an exact match. Mirrors
/// the `matchesFilter` rule (`endsWith(":*")` → `startsWith(slice(0,-1))`).
#[must_use]
pub fn event_type_matches(event_type: &str, pattern: &str) -> bool {
    if pattern.ends_with(":*") {
        let prefix = &pattern[..pattern.len() - 1];
        event_type.starts_with(prefix)
    } else {
        event_type == pattern
    }
}

/// Whether `event` satisfies every set criterion of `filter` (AND logic).
/// Field order and short-circuiting mirror the TS `matchesFilter`.
pub(crate) fn event_matches(filter: &SubscriptionFilter, event: &Event) -> bool {
    if filter.exclude_agent_events && is_agent_restricted_event_type(&event.event_type) {
        return false;
    }
    if filter.collaborator_only
        && !is_collaborator_event_type(&event.event_type)
        && !(filter.member_execution_events
            && intent_core::events::is_member_execution_event_type(&event.event_type))
    {
        return false;
    }
    if filter.exclude_channel_only && is_channel_only_event_type(&event.event_type) {
        return false;
    }
    if !filter.event_types.is_empty()
        && !filter
            .event_types
            .iter()
            .any(|p| event_type_matches(&event.event_type, p))
    {
        return false;
    }
    if !filter.actor_ids.is_empty() {
        match &event.actor.id {
            Some(id) if filter.actor_ids.iter().any(|a| a == id) => {}
            _ => return false,
        }
    }
    if !filter.exclude_actor_ids.is_empty() {
        if let Some(id) = &event.actor.id {
            if filter.exclude_actor_ids.iter().any(|a| a == id) {
                return false;
            }
        }
    }
    if !filter.actor_types.is_empty() && !filter.actor_types.contains(&event.actor.actor_type) {
        return false;
    }
    if let Some(since) = &filter.since {
        let keep = match (parse_iso(&event.timestamp), parse_iso(since)) {
            (Some(ev), Some(s)) => ev >= s,
            _ => event.timestamp.as_str() >= since.as_str(),
        };
        if !keep {
            return false;
        }
    }
    if let Some(ws) = &filter.workspace_id {
        if &event.workspace_id.0 != ws {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::{EventActor, WorkspaceId};
    use serde_json::json;

    fn event(event_type: &str, actor_id: Option<&str>, actor_type: ActorType) -> Event {
        Event {
            id: "01900000-0000-7000-8000-000000000000".to_string(),
            workspace_id: WorkspaceId::from("ws-1"),
            timestamp: "2026-01-01T00:00:00Z".to_string(),
            event_type: event_type.to_string(),
            actor: EventActor {
                actor_type,
                id: actor_id.map(std::string::ToString::to_string),
                ..Default::default()
            },
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({}),
        }
    }

    #[test]
    fn type_glob_prefix_and_exact() {
        assert!(event_type_matches("agent:idle", "agent:*"));
        assert!(event_type_matches("agent:stream:activity", "agent:*"));
        assert!(!event_type_matches("file:changed", "agent:*"));
        assert!(event_type_matches("file:changed", "file:changed"));
        assert!(!event_type_matches("file:changed", "file:created"));
        // `:*` keeps the colon: `agent*` (no colon) is an exact match only.
        assert!(!event_type_matches("agent:idle", "agent*"));
    }

    #[test]
    fn bare_star_expands_to_category_wildcards() {
        let resolved = resolve_event_types(&["*".to_string()]);
        assert_eq!(resolved, VALID_EVENT_CATEGORY_WILDCARDS);
        let f = SubscriptionFilter {
            event_types: resolved,
            ..Default::default()
        };
        assert!(event_matches(
            &f,
            &event("agent:idle", None, ActorType::Agent)
        ));
        assert!(event_matches(
            &f,
            &event("file:changed", None, ActorType::System)
        ));
        // `mcp:notification` is not a category wildcard → no match.
        assert!(!event_matches(
            &f,
            &event("mcp:notification", None, ActorType::System)
        ));
    }

    #[test]
    fn agent_bare_star_narrows_to_non_agent_categories() {
        let resolved = resolve_event_types_for_agent(&["*".to_string()]);
        assert_eq!(resolved, AGENT_SUBSCRIBABLE_CATEGORY_WILDCARDS);
        assert!(!resolved.contains(&"agent:*".to_string()));
        // Non-star entries pass through unchanged (rejection happens upstream).
        let passthrough = resolve_event_types_for_agent(&["file:changed".to_string()]);
        assert_eq!(passthrough, vec!["file:changed".to_string()]);
    }

    #[test]
    fn agent_restricted_event_types() {
        // Every `agent:`-prefixed type (including the pattern itself and the
        // observability events) plus `chat:stream:delta` is restricted.
        for t in [
            "agent:message",
            "agent:tool:call",
            "agent:*",
            "agent:woken-by-subscription",
            "agent:subscriptions-restored",
            "chat:stream:delta",
            "presence:changed",
            "note:presence",
            "discussion:message",
            "discussion:*",
            "discussion:reaction",
            "discussion:future-type",
            "prMonitor:refreshed",
        ] {
            assert!(is_agent_restricted_event_type(t), "{t} must be restricted");
        }
        for t in [
            "file:changed",
            "task:status-changed",
            "chat:stream",
            "note:updated",
            "prMonitor:changed",
        ] {
            assert!(!is_agent_restricted_event_type(t), "{t} must be allowed");
        }
    }

    #[test]
    fn exclude_agent_events_guards_match_time() {
        // A rehydrated legacy `agent:*` subscription (agent-owned) never
        // matches agent events or `chat:stream:delta`, but still matches the
        // other categories it named.
        let f = SubscriptionFilter {
            event_types: vec!["agent:*".to_string(), "file:*".to_string()],
            exclude_agent_events: true,
            ..Default::default()
        };
        assert!(!event_matches(
            &f,
            &event("agent:message", Some("a"), ActorType::Agent)
        ));
        assert!(!event_matches(
            &f,
            &event("agent:tool:call", Some("a"), ActorType::Agent)
        ));
        assert!(!event_matches(
            &f,
            &event("chat:stream:delta", Some("a"), ActorType::Agent)
        ));
        assert!(event_matches(
            &f,
            &event("file:changed", Some("a"), ActorType::Agent)
        ));

        // FE-facing subscriptions (flag unset) keep the full agent stream.
        let fe = SubscriptionFilter {
            event_types: vec!["agent:*".to_string()],
            ..Default::default()
        };
        assert!(event_matches(
            &fe,
            &event("agent:message", Some("a"), ActorType::Agent)
        ));
    }

    #[test]
    fn discussion_events_never_match_agent_filters_including_legacy_rows() {
        for patterns in [
            vec![],
            vec!["discussion:*".into()],
            vec!["discussion:message".into()],
        ] {
            let filter = SubscriptionFilter {
                event_types: patterns,
                exclude_agent_events: true,
                ..Default::default()
            };
            for kind in [
                "discussion:message",
                "discussion:reaction",
                "discussion:future-type",
            ] {
                assert!(!event_matches(
                    &filter,
                    &event(kind, Some("human"), ActorType::User)
                ));
            }
        }
        let human = SubscriptionFilter {
            event_types: vec!["discussion:*".into()],
            ..Default::default()
        };
        assert!(event_matches(
            &human,
            &event("discussion:message", Some("human"), ActorType::User)
        ));
    }

    #[test]
    fn collaborator_only_guards_match_time() {
        // A non-administrator's subscription may NAME owner-only patterns
        // (`terminal:*`, `settings:changed`, even an empty filter = all
        // types); none of them ever deliver an off-allowlist event, while
        // allowlisted types under the same patterns still match.
        let f = SubscriptionFilter {
            event_types: vec![
                "terminal:*".to_string(),
                "note:*".to_string(),
                "settings:changed".to_string(),
                "host:exec:stdout".to_string(),
            ],
            collaborator_only: true,
            ..Default::default()
        };
        for denied in [
            "terminal:data",
            "settings:changed",
            "host:exec:stdout",
            "note:bogus",
        ] {
            assert!(
                !event_matches(&f, &event(denied, Some("a"), ActorType::User)),
                "{denied} must not reach a collaborator"
            );
        }
        assert!(event_matches(
            &f,
            &event("note:updated", Some("a"), ActorType::User)
        ));

        let all = SubscriptionFilter {
            collaborator_only: true,
            ..Default::default()
        };
        assert!(!event_matches(
            &all,
            &event("terminal:data", None, ActorType::System)
        ));
        assert!(!event_matches(
            &all,
            &event("settings:changed", None, ActorType::System)
        ));
        assert!(event_matches(
            &all,
            &event("task:status-changed", None, ActorType::User)
        ));

        // Administrator-owned subscriptions (flag unset) keep the full stream.
        let owner = SubscriptionFilter {
            event_types: vec!["terminal:*".to_string()],
            ..Default::default()
        };
        assert!(event_matches(
            &owner,
            &event("terminal:data", None, ActorType::System)
        ));
    }

    /// Multiplayer w5: with `exclude_channel_only` set (the raw firehose),
    /// `note:presence` never matches — not through `note:*`, the exact type
    /// or an unfiltered pattern list, owner or collaborator — while the
    /// other `note:*` types and `presence:changed` still do. A channel
    /// forwarder (flag unset) keeps matching it.
    #[test]
    fn exclude_channel_only_keeps_note_presence_off_the_firehose() {
        for (patterns, collaborator_only) in [
            (vec!["note:*".to_string()], false),
            (vec![NOTE_PRESENCE.to_string()], false),
            (vec![], false),
            (vec!["note:*".to_string()], true),
            (vec![NOTE_PRESENCE.to_string()], true),
        ] {
            let f = SubscriptionFilter {
                event_types: patterns.clone(),
                collaborator_only,
                exclude_channel_only: true,
                ..Default::default()
            };
            assert!(
                !event_matches(&f, &event(NOTE_PRESENCE, None, ActorType::System)),
                "{patterns:?} (collaborator_only={collaborator_only}) must not deliver note:presence"
            );
            if patterns.iter().all(|p| p != NOTE_PRESENCE) {
                assert!(
                    event_matches(&f, &event("note:updated", Some("a"), ActorType::User)),
                    "{patterns:?}: note:updated still flows"
                );
            }
        }
        let workspace = SubscriptionFilter {
            event_types: vec![PRESENCE_CHANGED.to_string()],
            exclude_channel_only: true,
            ..Default::default()
        };
        assert!(event_matches(
            &workspace,
            &event(PRESENCE_CHANGED, None, ActorType::System)
        ));
        let channel = SubscriptionFilter {
            event_types: vec![NOTE_PRESENCE.to_string()],
            collaborator_only: true,
            ..Default::default()
        };
        assert!(event_matches(
            &channel,
            &event(NOTE_PRESENCE, None, ActorType::System)
        ));
    }

    #[test]
    fn empty_event_types_matches_all() {
        let f = SubscriptionFilter::default();
        assert!(event_matches(
            &f,
            &event("anything:happens", None, ActorType::User)
        ));
    }

    #[test]
    fn exclude_self_drops_same_actor() {
        let f = SubscriptionFilter::for_subscriber(
            &["agent:*".to_string()],
            Some("agent-7"),
            true,
            None,
        );
        assert_eq!(f.exclude_actor_ids, vec!["agent-7".to_string()]);
        assert_eq!(f.batch_window, Some(DEFAULT_BATCH_WINDOW));
        // Same actor → dropped; a different actor → kept; no actor id → kept.
        assert!(!event_matches(
            &f,
            &event("agent:idle", Some("agent-7"), ActorType::Agent)
        ));
        assert!(event_matches(
            &f,
            &event("agent:idle", Some("agent-9"), ActorType::Agent)
        ));
        assert!(event_matches(
            &f,
            &event("agent:idle", None, ActorType::Agent)
        ));
    }

    #[test]
    fn exclude_self_disabled_keeps_own_events() {
        let f = SubscriptionFilter::for_subscriber(
            &["agent:*".to_string()],
            Some("agent-7"),
            false,
            Some(Duration::from_millis(0)),
        );
        assert!(f.exclude_actor_ids.is_empty());
        // Zero window is treated as unset → default.
        assert_eq!(f.batch_window, Some(DEFAULT_BATCH_WINDOW));
        assert!(event_matches(
            &f,
            &event("agent:idle", Some("agent-7"), ActorType::Agent)
        ));
    }

    #[test]
    fn actor_type_and_since_filters() {
        let mut f = SubscriptionFilter {
            actor_types: vec![ActorType::Agent],
            ..Default::default()
        };
        assert!(event_matches(
            &f,
            &event("note:created", Some("a"), ActorType::Agent)
        ));
        assert!(!event_matches(
            &f,
            &event("note:created", Some("u"), ActorType::User)
        ));

        f.actor_types.clear();
        f.since = Some("2026-01-01T00:00:00Z".to_string());
        let mut older = event("note:created", None, ActorType::System);
        older.timestamp = "2025-12-31T23:59:59Z".to_string();
        assert!(!event_matches(&f, &older));
        let mut newer = event("note:created", None, ActorType::System);
        newer.timestamp = "2026-02-01T00:00:00Z".to_string();
        assert!(event_matches(&f, &newer));
    }
}
